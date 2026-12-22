"""Core py-libp2p node hosting TLS 1.3, Circuit Relay v2, DCUtR, AutoNAT, KadDHT, and RpcFrame RPCs."""

from __future__ import annotations

from contextlib import AsyncExitStack, asynccontextmanager
import ctypes
from dataclasses import dataclass, field
import hashlib
import ipaddress
import logging
from pathlib import Path
import sys
import threading
import time
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple, TypeVar

import libp2p
from libp2p.host.autonat.autonat import AutoNATService
from libp2p.kad_dht.kad_dht import DHTMode, KadDHT
from libp2p.peer.id import ID
from libp2p.peer.peerinfo import PeerInfo, info_from_p2p_addr
from libp2p.relay.circuit_v2.config import RelayConfig, RelayRole
from libp2p.relay.circuit_v2.dcutr import DCUtRProtocol
from libp2p.relay.circuit_v2.protocol import CircuitV2Protocol, PROTOCOL_ID as HOP_PROTOCOL_ID
from libp2p.relay.circuit_v2.resources import RelayLimits
from libp2p.relay.circuit_v2.transport import CircuitV2Transport
from libp2p.security.tls.transport import PROTOCOL_ID as TLS_PROTOCOL_ID, TLSTransport
from libp2p.tools.anyio_service import background_trio_service
import multiaddr
import trio

from ..config import (
    DEFAULT_DHT_MAX_PEERS_PER_SUBNET,
    DEFAULT_RELAY_MAX_CIRCUIT_BYTES,
    DEFAULT_RELAY_MAX_CIRCUIT_CONNS,
    DEFAULT_RELAY_MAX_DURATION_SEC,
    DEFAULT_RELAY_MAX_RESERVATIONS,
    DEFAULT_RELAY_RESERVATION_TTL_SEC,
    P2P_DHT_PROTOCOL_PREFIX,
    P2P_MAX_FRAME_BYTES,
    P2P_STORAGE_PROTOCOL,
)
from ..proto import storage_pb2
from .dht_validator import build_dht_validator
from .framing import P2PRpcError, read_frame, write_frame
from .identity import load_or_create_keypair
from .trio_runner import TrioLoopRunner

logger = logging.getLogger("P2PNode")

RpcHandler = Callable[[bytes], bytes]
R = TypeVar("R")


def _is_wildcard_multiaddr(addr: str) -> bool:
    """Return True for unroutable wildcard bind multiaddrs (0.0.0.0 or ::)."""
    return "/ip4/0.0.0.0/" in addr or "/ip6/::/" in addr


def _openssl_version_banner(lib: ctypes.CDLL) -> str:
    """Return OpenSSL_version(0) string for a loaded SSL library, or '' if unavailable."""
    fn = getattr(lib, "OpenSSL_version", None)
    if not callable(fn):
        return ""
    try:
        fn.argtypes = [ctypes.c_int]
        fn.restype = ctypes.c_char_p
        raw = fn(0)
        return raw.decode("utf-8", errors="ignore").strip() if raw else ""
    except Exception:
        return ""


def _version_vendor_and_major(banner: str) -> Tuple[str, str]:
    """Extract (vendor, major) from e.g. 'OpenSSL 3.5.9 29 Sep 2026' or 'LibreSSL 3.3.6'."""
    parts = (banner or "").strip().split()
    if len(parts) < 2:
        return ("", "")
    vendor = parts[0]
    major = parts[1].split(".", 1)[0]
    return (vendor, major)


def _resolve_darwin_libssl() -> ctypes.CDLL:
    """Resolve ABI-compatible OpenSSL SSL_CTX_set_verify on macOS, rejecting LibreSSL."""
    import _ssl
    import ssl

    py_banner = ssl.OPENSSL_VERSION
    py_vendor, py_major = _version_vendor_and_major(py_banner)

    def _try_load(target: Optional[str], *, require_exact: bool = False) -> Optional[ctypes.CDLL]:
        try:
            lib = ctypes.CDLL(target)
        except OSError:
            return None
        if not hasattr(lib, "SSL_CTX_set_verify"):
            return None
        lib_banner = _openssl_version_banner(lib)
        lib_vendor, lib_major = _version_vendor_and_major(lib_banner)
        if require_exact:
            if not lib_banner or lib_banner != py_banner:
                return None
        else:
            if py_vendor and (lib_vendor != py_vendor or lib_major != py_major):
                return None
            if lib_banner and py_banner and lib_banner != py_banner:
                logger.warning(
                    "macOS libssl version '%s' differs from Python '%s'; "
                    "if TLS instability occurs, recreate .venv with Homebrew Python "
                    "(`uv venv --python /opt/homebrew/bin/python3.12`).",
                    lib_banner,
                    py_banner,
                )
        return lib

    ssl_file = getattr(_ssl, "__file__", None)
    if ssl_file:
        lib = _try_load(str(ssl_file), require_exact=False)
        if lib is not None:
            return lib

    # Only accept dlopen(NULL) if its OpenSSL_version(0) matches CPython's ssl.OPENSSL_VERSION
    # exactly; uv's standalone macOS Python hides OpenSSL symbols, causing CDLL(None) to hit
    # Apple's ABI-incompatible /usr/lib/libssl.48.dylib (LibreSSL 3.3.6).
    lib = _try_load(None, require_exact=True)
    if lib is not None:
        return lib

    bundled_candidates: List[Path] = [
        Path(sys.base_prefix) / "lib" / "libssl.3.dylib",
        Path(sys.base_prefix) / "lib" / "libssl.dylib",
    ]
    if ssl_file:
        ssl_path = Path(ssl_file).resolve()
        bundled_candidates.append(ssl_path.parent / "libssl.3.dylib")
        if len(ssl_path.parents) > 1:
            bundled_candidates.append(ssl_path.parents[1] / "libssl.3.dylib")

    for candidate_path in bundled_candidates:
        if candidate_path.is_file():
            lib = _try_load(str(candidate_path), require_exact=False)
            if lib is not None:
                return lib

    darwin_candidates = (
        "/opt/homebrew/opt/openssl@3/lib/libssl.3.dylib",
        "/opt/homebrew/opt/openssl@3/lib/libssl.dylib",
        "/usr/local/opt/openssl@3/lib/libssl.3.dylib",
        "/usr/local/opt/openssl@3/lib/libssl.dylib",
        "/opt/homebrew/lib/libssl.3.dylib",
        "/usr/local/lib/libssl.3.dylib",
        "/opt/local/lib/openssl3/libssl.3.dylib",
        "/opt/local/lib/libssl.3.dylib",
    )
    for candidate in darwin_candidates:
        if Path(candidate).is_file():
            lib = _try_load(candidate, require_exact=False)
            if lib is not None:
                return lib

    raise RuntimeError(
        f"Could not locate a macOS OpenSSL library matching Python's '{py_banner}' "
        "(uv's standalone macOS Python statically hides OpenSSL symbols, and Apple's "
        "system LibreSSL is ABI-incompatible). Recommended fix:\n"
        "  brew install python@3.12 && rm -rf .venv && "
        "uv venv --python /opt/homebrew/bin/python3.12 && uv sync\n"
        "Alternative (if matching OpenSSL 3.x ABI): brew install openssl@3"
    )


def _patch_darwin_libssl() -> None:
    """Prevent py-libp2p's openssl_verify from falling through to Apple's /usr/lib/libssl.dylib."""
    if sys.platform != "darwin":
        return
    from libp2p.security.tls import openssl_verify

    if getattr(openssl_verify, "_opengp_darwin_patched", False):
        return
    openssl_verify._load_libssl = _resolve_darwin_libssl
    openssl_verify._opengp_darwin_patched = True  # type: ignore[attr-defined]


def parse_host_proto(host: str, *, allow_dns: bool = False) -> Tuple[str, str]:
    """Parse an IPv4/IPv6 literal (or optional DNS hostname) into (multiaddr_proto, canonical_value)."""
    cleaned = (host or "").strip()
    if not cleaned:
        suffix = " or hostname" if allow_dns else ""
        raise ValueError(f"Host must be a non-empty IP address{suffix}")
    if cleaned.startswith("[") and cleaned.endswith("]"):
        cleaned = cleaned[1:-1].strip()
    if "%" in cleaned:
        raise ValueError(
            f"IPv6 zone/scope IDs are not supported in libp2p multiaddrs: {host!r}. "
            "Use a global/ULA IPv6 address or '::'."
        )
    try:
        ip = ipaddress.ip_address(cleaned)
        return ("ip6", ip.compressed) if ip.version == 6 else ("ip4", ip.compressed)
    except ValueError:
        if (
            allow_dns
            and ":" not in cleaned
            and "/" not in cleaned
            and not any(ch.isspace() for ch in cleaned)
        ):
            try:
                multiaddr.Multiaddr(f"/dns/{cleaned}")
            except Exception as exc:
                raise ValueError(f"Invalid DNS hostname {host!r}: {exc}") from exc
            return ("dns", cleaned)
        suffix = " or DNS hostname" if allow_dns else ""
        raise ValueError(
            f"Invalid host {host!r}: expected an IPv4 or IPv6 address{suffix}"
        ) from None


def normalize_multiaddr(addr: str, *, require_peer_id: bool = False) -> str:
    """Validate and canonicalize a libp2p multiaddr string (including IPv6 compression)."""
    cleaned = (addr or "").strip()
    if not cleaned.startswith("/"):
        raise ValueError(
            f"Invalid multiaddr {addr!r}: must start with '/' "
            "(e.g. /ip6/<addr>/tcp/<port>/p2p/<peer_id>)"
        )
    try:
        ma = multiaddr.Multiaddr(cleaned)
    except Exception as exc:
        raise ValueError(
            f"Invalid multiaddr {addr!r} (for IPv6 use /ip6/<addr>/tcp/<port> without "
            f"brackets or %zone): {exc}"
        ) from exc
    if require_peer_id and not ma.get_peer_id():
        raise ValueError(f"Multiaddr {addr!r} is missing a /p2p/<peer_id> component")
    return str(ma)


def make_dht_target_key(seed: str | bytes) -> bytes:
    """Create a 34-byte SHA-256 multihash target key compatible with py-libp2p FIND_NODE."""
    raw = seed.encode("utf-8") if isinstance(seed, str) else bytes(seed)
    return bytes([0x12, 0x20]) + hashlib.sha256(raw).digest()


def default_relay_limits() -> RelayLimits:
    """Return high Circuit Relay v2 limits sized for multi-MB activations and 6+ peers."""
    return RelayLimits(
        duration=DEFAULT_RELAY_MAX_DURATION_SEC,
        data=DEFAULT_RELAY_MAX_CIRCUIT_BYTES,
        max_circuit_conns=DEFAULT_RELAY_MAX_CIRCUIT_CONNS,
        max_reservations=DEFAULT_RELAY_MAX_RESERVATIONS,
        reservation_ttl=DEFAULT_RELAY_RESERVATION_TTL_SEC,
    )


@dataclass
class P2PNodeConfig:
    """Configuration for a py-libp2p host participating in the OpenGP mesh/storage overlay."""

    role: str = "passive"  # "passive" (DHT server), "active" (DHT client), or "relay"
    listen_host: Optional[str] = "127.0.0.1"
    listen_port: int = 0  # < 0 disables listening (useful for client-only active nodes)
    advertise_host: Optional[str] = None
    key_path: Optional[Path] = None
    bootstrap_addrs: List[str] = field(default_factory=list)
    relay_addrs: List[str] = field(default_factory=list)
    psk: Optional[str] = None
    enable_dht: bool = True
    dht_persist_dir: Optional[Path] = None
    dht_protocol_prefix: str = P2P_DHT_PROTOCOL_PREFIX
    dht_max_peers_per_subnet: int = DEFAULT_DHT_MAX_PEERS_PER_SUBNET
    dht_enable_random_walk: bool = False
    enable_relay_hop: bool = False
    enable_relay_client: bool = True
    enable_dcutr: bool = True
    enable_autonat: bool = True
    relay_limits: Optional[RelayLimits] = None
    rpc_protocol: str = P2P_STORAGE_PROTOCOL
    enable_rpc_server: Optional[bool] = None
    max_frame_bytes: int = P2P_MAX_FRAME_BYTES


class _CircuitRegistryShim:
    """Dict-like shim preventing py-libp2p 0.8.3 _active_relays peer-ID collisions."""

    def __init__(self, live_circuits: Dict[Tuple[int, int], Tuple[Any, Any]]) -> None:
        self._live_circuits = live_circuits

    def __setitem__(self, _key: Any, _value: Any) -> None:
        return None

    def __contains__(self, _key: Any) -> bool:
        return False

    def values(self) -> List[Tuple[Any, Any]]:
        return list(self._live_circuits.values())

    def clear(self) -> None:
        self._live_circuits.clear()


class _SafeCircuitV2Protocol(CircuitV2Protocol):
    """CircuitV2Protocol subclass isolating teardown to each circuit's own stream pair."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self._live_circuits: Dict[Tuple[int, int], Tuple[Any, Any]] = {}
        self._active_relays = _CircuitRegistryShim(self._live_circuits)  # type: ignore[assignment]

    async def _relay_data(
        self,
        src_stream: Any,
        dst_stream: Any,
        peer_id: Any,
        deadline: Optional[float] = None,
        circuit_data_limit: Optional[List[int]] = None,
    ) -> None:
        a, b = id(src_stream), id(dst_stream)
        pair_key = (a, b) if a <= b else (b, a)
        self._live_circuits[pair_key] = (src_stream, dst_stream)
        try:
            await super()._relay_data(
                src_stream,
                dst_stream,
                peer_id,
                deadline=deadline,
                circuit_data_limit=circuit_data_limit,
            )
        finally:
            self._live_circuits.pop(pair_key, None)
            with trio.CancelScope(shield=True):
                await self._close_stream(src_stream)
                await self._close_stream(dst_stream)


class P2PNode:
    """Synchronous facade over a Trio-hosted py-libp2p node with TLS 1.3 and NAT traversal."""

    def __init__(self, config: P2PNodeConfig) -> None:
        if config.role not in ("passive", "active", "relay"):
            raise ValueError(
                f"Invalid P2PNodeConfig.role '{config.role}'; expected 'passive', 'active', or 'relay'"
            )
        self.config = config
        self._runner = TrioLoopRunner(name=f"p2p-{config.role}")
        self._handlers_lock = threading.RLock()
        self._rpc_handlers: Dict[str, RpcHandler] = {}

        self._host: Optional[Any] = None
        self._dht: Optional[KadDHT] = None
        self._relay_protocol: Optional[CircuitV2Protocol] = None
        self._circuit_transport: Optional[CircuitV2Transport] = None
        self._dcutr: Optional[DCUtRProtocol] = None
        self._autonat: Optional[AutoNATService] = None
        self._nursery: Optional[trio.Nursery] = None

        self._peer_id: str = ""
        self._listen_addrs: List[str] = []
        self._relayed_addrs: List[str] = []

        (
            self._eff_listen_proto,
            self._eff_listen_ip,
            self._adv_proto,
            self._adv_val,
        ) = self._resolve_listen_and_advertise()

    def _resolve_listen_and_advertise(
        self,
    ) -> Tuple[Optional[str], Optional[str], Optional[str], Optional[str]]:
        if self.config.listen_port < 0:
            return (None, None, None, None)

        listen_proto, listen_ip = parse_host_proto(
            self.config.listen_host or "", allow_dns=False
        )
        adv_raw = (self.config.advertise_host or "").strip()
        adv_proto, adv_val = (
            parse_host_proto(adv_raw, allow_dns=True) if adv_raw else (None, None)
        )

        if listen_proto == "ip6" and ipaddress.IPv6Address(listen_ip).is_link_local:
            logger.warning(
                "listen_host '%s' is IPv6 link-local (fe80::/10); peers cannot dial it "
                "via libp2p multiaddrs without zone IDs. Use a global/ULA IPv6 address or '::'.",
                listen_ip,
            )
        if adv_proto == "ip6" and adv_val and ipaddress.IPv6Address(adv_val).is_link_local:
            logger.warning(
                "advertise_host '%s' is IPv6 link-local (fe80::/10); remote peers cannot "
                "dial it via libp2p multiaddrs. Use a global/ULA IPv6 address.",
                adv_val,
            )

        if listen_proto == "ip4" and listen_ip == "0.0.0.0" and adv_proto == "ip6":
            logger.info(
                "Upgrading wildcard listen_host '0.0.0.0' to '::' to listen on IPv6 "
                "for advertise_host '%s'",
                adv_val,
            )
            listen_proto, listen_ip = "ip6", "::"
        elif listen_proto == "ip4" and adv_proto == "ip6":
            raise ValueError(
                f"Cannot advertise IPv6 address '{adv_val}' while listening on "
                f"IPv4-only host '{listen_ip}'; pass --host :: or --host {adv_val}."
            )
        elif listen_proto == "ip6" and listen_ip != "::" and adv_proto == "ip4":
            raise ValueError(
                f"Cannot advertise IPv4 address '{adv_val}' while listening on "
                f"IPv6-only host '{listen_ip}'; pass --host 0.0.0.0, --host ::, "
                "or an IPv4 --host."
            )

        return (listen_proto, listen_ip, adv_proto, adv_val)

    @property
    def is_running(self) -> bool:
        return self._runner.is_running and self._host is not None

    @property
    def peer_id(self) -> str:
        return self._peer_id

    @property
    def listen_addrs(self) -> List[str]:
        return list(self._listen_addrs)

    @property
    def relayed_addrs(self) -> List[str]:
        return list(self._relayed_addrs)

    @property
    def all_addrs(self) -> List[str]:
        seen = set()
        out: List[str] = []
        for addr in self._listen_addrs + self._relayed_addrs:
            if addr not in seen:
                seen.add(addr)
                out.append(addr)
        return out

    @property
    def primary_addr(self) -> str:
        addrs = self.all_addrs
        return addrs[0] if addrs else ""

    @property
    def bound_tcp_port(self) -> int:
        for addr_str in self._listen_addrs:
            try:
                val = multiaddr.Multiaddr(addr_str).value_for_protocol("tcp")
                if val is not None:
                    return int(val)
            except Exception:
                continue
        return 0

    def register_rpc_handler(self, method: str, handler: RpcHandler) -> None:
        with self._handlers_lock:
            self._rpc_handlers[method] = handler

    def _build_listen_maddrs(self) -> List[multiaddr.Multiaddr]:
        if self._eff_listen_proto is None or self._eff_listen_ip is None:
            return []
        return [
            multiaddr.Multiaddr(
                f"/{self._eff_listen_proto}/{self._eff_listen_ip}/tcp/{int(self.config.listen_port)}"
            )
        ]

    def _build_relay_roles(self) -> RelayRole:
        roles = RelayRole.STOP
        if self.config.enable_relay_client:
            roles |= RelayRole.CLIENT
        if self.config.enable_relay_hop or self.config.role == "relay":
            roles |= RelayRole.HOP
        return roles

    def _build_addrs_factory(
        self,
    ) -> Callable[[Sequence[multiaddr.Multiaddr]], List[multiaddr.Multiaddr]]:
        listen_proto = self._eff_listen_proto
        listen_ip = self._eff_listen_ip
        adv_proto = self._adv_proto
        adv_val = self._adv_val
        should_rewrite = (
            listen_proto is not None
            and listen_ip is not None
            and adv_proto is not None
            and adv_val is not None
            and (adv_proto, adv_val) != (listen_proto, listen_ip)
        )

        def _addrs_factory(
            candidates: Sequence[multiaddr.Multiaddr],
        ) -> List[multiaddr.Multiaddr]:
            rewritten: List[multiaddr.Multiaddr] = []
            seen: set[str] = set()
            for ma in candidates:
                new_ma = ma
                if should_rewrite:
                    names = {p.name for p in ma.protocols()}
                    if "p2p-circuit" not in names:
                        try:
                            tcp_port = ma.value_for_protocol("tcp")
                        except Exception:
                            tcp_port = None
                        try:
                            host_val = ma.value_for_protocol(listen_proto)  # type: ignore[arg-type]
                        except Exception:
                            host_val = None
                        if host_val is not None:
                            try:
                                host_val = ipaddress.ip_address(host_val).compressed
                            except ValueError:
                                pass
                        if tcp_port is not None and host_val == listen_ip:
                            new_ma = multiaddr.Multiaddr(
                                f"/{adv_proto}/{adv_val}/tcp/{tcp_port}"
                            )
                key = str(new_ma)
                if key not in seen:
                    seen.add(key)
                    rewritten.append(new_ma)
            non_wild = [ma for ma in rewritten if not _is_wildcard_multiaddr(str(ma))]
            return non_wild if non_wild else rewritten

        return _addrs_factory

    def _compute_advertised_listen_addrs(self, host: Any) -> List[str]:
        return [str(a) for a in host.get_addrs()]

    def _install_client_isolation_guard(self, host: Any, dht: KadDHT) -> None:
        """Ensure DHTMode.CLIENT peers never enter passive SERVER routing tables."""
        orig_add_peer = dht.routing_table.add_peer
        proto_str = str(dht.protocol_id)

        async def _guarded_add_peer(
            peer_obj: Any, *, skip_server_mode_check: bool = False
        ) -> bool:
            target_id = peer_obj.peer_id if isinstance(peer_obj, PeerInfo) else peer_obj
            try:
                peer_protocols = host.get_peerstore().get_protocols(target_id)
                if peer_protocols is not None and len(peer_protocols) > 0:
                    if proto_str not in peer_protocols:
                        return False
            except Exception:
                pass
            return await orig_add_peer(
                peer_obj, skip_server_mode_check=skip_server_mode_check
            )

        dht.routing_table.add_peer = _guarded_add_peer  # type: ignore[method-assign]

    def _install_dht_peer_routing_guard(self, host: Any, dht: KadDHT) -> None:
        """Skip DHT queries and filter results for identified peers lacking the KAD protocol."""
        proto_str = str(dht.protocol_id)

        def _is_non_kad_peer(pid: ID) -> bool:
            try:
                protos = host.get_peerstore().get_protocols(pid)
                if protos is not None and len(protos) > 0 and proto_str not in protos:
                    return True
            except Exception:
                pass
            return False

        orig_query = dht.peer_routing._query_peer_for_closest

        async def _guarded_query(peer: ID, target_key: bytes) -> List[ID]:
            if _is_non_kad_peer(peer):
                return []
            return await orig_query(peer, target_key)

        orig_find_closest = dht.peer_routing.find_closest_peers_network

        async def _guarded_find_closest(target_key: bytes, count: int = 20) -> List[ID]:
            peers = await orig_find_closest(target_key, count=count)
            return [p for p in peers if not _is_non_kad_peer(p)]

        dht.peer_routing._query_peer_for_closest = _guarded_query  # type: ignore[method-assign]
        dht.peer_routing.find_closest_peers_network = _guarded_find_closest  # type: ignore[method-assign]

    async def _handle_rpc_stream(self, stream: Any) -> None:
        try:
            req_frame = await read_frame(stream, max_bytes=self.config.max_frame_bytes)
            method = req_frame.method

            with self._handlers_lock:
                handler = self._rpc_handlers.get(method)

            if handler is None:
                resp = storage_pb2.RpcFrame(
                    method=method,
                    is_end=True,
                    error_code="INVALID_ARGUMENT",
                    error=f"Unknown RPC method '{method}'",
                )
            else:
                try:
                    resp_bytes = await trio.to_thread.run_sync(handler, req_frame.payload)
                    resp = storage_pb2.RpcFrame(
                        method=method,
                        payload=resp_bytes,
                        is_end=True,
                    )
                except P2PRpcError as exc:
                    resp = storage_pb2.RpcFrame(
                        method=method,
                        is_end=True,
                        error_code=exc.error_code,
                        error=exc.message,
                    )
                except Exception as exc:
                    logger.exception("RPC handler '%s' raised error", method)
                    resp = storage_pb2.RpcFrame(
                        method=method,
                        is_end=True,
                        error_code="INTERNAL",
                        error=str(exc),
                    )

            await write_frame(stream, resp, max_bytes=self.config.max_frame_bytes)
        except P2PRpcError as exc:
            try:
                await write_frame(
                    stream,
                    storage_pb2.RpcFrame(
                        is_end=True,
                        error_code=exc.error_code,
                        error=exc.message,
                    ),
                    max_bytes=self.config.max_frame_bytes,
                )
            except Exception:
                pass
        except EOFError:
            pass
        except Exception as exc:
            logger.debug("Inbound stream closed with error: %s", exc)
        finally:
            with trio.CancelScope(shield=True):
                try:
                    await stream.close()
                except Exception:
                    pass

    def _has_live_connection(self, host: Any, pid: ID) -> bool:
        try:
            conns = host.get_network().get_connections(pid)
            return any(not getattr(c, "is_closed", False) for c in conns)
        except Exception:
            try:
                conns = host.get_network().connections.get(pid) or []
                return any(not getattr(c, "is_closed", False) for c in conns)
            except Exception:
                return False

    async def _purge_closed_connections_async(self, pid: ID) -> None:
        """Purge stale closed Swarm connections so BasicHost.connect() won't short-circuit."""
        if self._host is None or self._has_live_connection(self._host, pid):
            return
        try:
            conns = self._host.get_network().get_connections(pid)
        except Exception:
            conns = []
        if conns:
            await self._disconnect_quietly(pid)

    async def _wait_for_identify_protocols(self, host: Any, pid: ID, max_wait: float = 0.5) -> None:
        deadline = trio.current_time() + max_wait
        while trio.current_time() < deadline:
            try:
                protos = host.get_peerstore().get_protocols(pid)
                if protos:
                    return
            except Exception:
                pass
            await trio.sleep(0.02)

    async def _connect_multiaddr_async(self, addr_str: str, add_to_dht: bool = True) -> ID:
        assert self._host is not None
        ma = multiaddr.Multiaddr(addr_str)
        if self._circuit_transport is not None and self._circuit_transport.can_dial(ma):
            relay_ma, target_id = self._circuit_transport.parse_circuit_ma(ma)
            relay_pinfo = info_from_p2p_addr(relay_ma)
            if not self._has_live_connection(self._host, relay_pinfo.peer_id):
                await self._purge_closed_connections_async(relay_pinfo.peer_id)
                await self._host.connect(relay_pinfo)
                await self._wait_for_identify_protocols(
                    self._host, relay_pinfo.peer_id, max_wait=0.2
                )
            self._host.get_peerstore().add_addrs(target_id, [ma], ttl=3600)
            if not self._has_live_connection(self._host, target_id):
                await self._purge_closed_connections_async(target_id)
                await self._circuit_transport.dial(ma)
        else:
            pinfo = info_from_p2p_addr(ma)
            target_id = pinfo.peer_id
            if not self._has_live_connection(self._host, target_id):
                await self._purge_closed_connections_async(target_id)
                await self._host.connect(pinfo)

        if str(target_id) != self._peer_id:
            await self._wait_for_identify_protocols(self._host, target_id)
            if add_to_dht and self._dht is not None:
                await self._dht.add_peer(target_id)
        return target_id

    async def _reserve_relay_async(self, relay_addr_str: str) -> str:
        assert self._host is not None
        assert self._circuit_transport is not None
        assert self._nursery is not None

        relay_ma = multiaddr.Multiaddr(relay_addr_str)
        relay_pinfo = info_from_p2p_addr(relay_ma)
        if not self._has_live_connection(self._host, relay_pinfo.peer_id):
            await self._purge_closed_connections_async(relay_pinfo.peer_id)
            await self._host.connect(relay_pinfo)

        stream = await self._host.new_stream(relay_pinfo.peer_id, [HOP_PROTOCOL_ID])
        try:
            ok = await self._circuit_transport.reserve(
                stream, relay_pinfo.peer_id, self._nursery
            )
        finally:
            try:
                await stream.close()
            except Exception:
                pass

        if not ok:
            raise RuntimeError(f"Relay reservation rejected by {relay_addr_str}")

        circuit_addr = f"{relay_ma}/p2p-circuit/p2p/{self._peer_id}"
        if circuit_addr not in self._relayed_addrs:
            self._relayed_addrs.append(circuit_addr)
        return circuit_addr

    def start(self, startup_timeout: float = 20.0) -> None:
        """Start the py-libp2p host and background services inside a Trio thread."""
        if self.is_running:
            return

        @asynccontextmanager
        async def _lifecycle(nursery: trio.Nursery):
            _patch_darwin_libssl()
            kp = load_or_create_keypair(self.config.key_path)
            sec_opt = {TLS_PROTOCOL_ID: TLSTransport(libp2p_keypair=kp)}
            host = libp2p.new_host(
                key_pair=kp,
                sec_opt=sec_opt,
                psk=self.config.psk,
                bootstrap_allow_ipv6=True,
                addrs_factory=self._build_addrs_factory(),
            )

            limits = self.config.relay_limits or default_relay_limits()
            relay_roles = self._build_relay_roles()
            allow_hop = self.config.enable_relay_hop or (self.config.role == "relay")
            relay_config = RelayConfig(
                roles=relay_roles,
                limits=limits,
                reservation_ttl=limits.reservation_ttl,
                max_circuit_duration=limits.duration,
                max_circuit_bytes=limits.data,
            )
            relay_protocol = _SafeCircuitV2Protocol(host, limits=limits, allow_hop=allow_hop)
            circuit_transport = CircuitV2Transport(host, relay_protocol, relay_config)

            dcutr: Optional[DCUtRProtocol] = None
            if self.config.enable_dcutr:
                dcutr = DCUtRProtocol(host)

            autonat: Optional[AutoNATService] = None
            if self.config.enable_autonat:
                autonat = AutoNATService(host, serve=(self.config.role == "relay"))

            dht: Optional[KadDHT] = None
            if self.config.enable_dht:
                dht_mode = DHTMode.CLIENT if self.config.role == "active" else DHTMode.SERVER
                persist_str: Optional[str] = None
                if self.config.dht_persist_dir is not None:
                    self.config.dht_persist_dir.mkdir(parents=True, exist_ok=True)
                    persist_str = str(self.config.dht_persist_dir)
                dht = KadDHT(
                    host=host,
                    mode=dht_mode,
                    enable_random_walk=self.config.dht_enable_random_walk,
                    validator=build_dht_validator(),
                    validator_changed=True,
                    protocol_prefix=self.config.dht_protocol_prefix,
                    strict_validation=True,
                    persist_dir=persist_str,
                    max_peers_per_subnet=self.config.dht_max_peers_per_subnet,
                )
                if dht_mode == DHTMode.SERVER:
                    self._install_client_isolation_guard(host, dht)
                self._install_dht_peer_routing_guard(host, dht)

            with self._handlers_lock:
                has_handlers = bool(self._rpc_handlers)
            should_serve_rpc = (
                self.config.enable_rpc_server
                if self.config.enable_rpc_server is not None
                else has_handlers
            )
            if should_serve_rpc:
                host.set_stream_handler(self.config.rpc_protocol, self._handle_rpc_stream)

            listen_maddrs = self._build_listen_maddrs()
            async with AsyncExitStack() as stack:
                await stack.enter_async_context(host.run(listen_addrs=listen_maddrs))
                await stack.enter_async_context(background_trio_service(relay_protocol))
                if dcutr is not None:
                    await stack.enter_async_context(background_trio_service(dcutr))
                if dht is not None:
                    await stack.enter_async_context(background_trio_service(dht))

                self._host = host
                self._dht = dht
                self._relay_protocol = relay_protocol
                self._circuit_transport = circuit_transport
                self._dcutr = dcutr
                self._autonat = autonat
                self._nursery = nursery
                self._peer_id = str(host.get_id())
                self._listen_addrs = self._compute_advertised_listen_addrs(host)
                self._relayed_addrs = []

                for b_addr in self.config.bootstrap_addrs:
                    ep = (b_addr or "").strip()
                    if not ep:
                        continue
                    try:
                        await self._connect_multiaddr_async(ep, add_to_dht=True)
                    except Exception as exc:
                        logger.warning(
                            "Peer [%s] bootstrap connect to %s failed: %s",
                            self._peer_id,
                            ep,
                            exc,
                        )

                for r_addr in self.config.relay_addrs:
                    ep = (r_addr or "").strip()
                    if not ep:
                        continue
                    try:
                        await self._reserve_relay_async(ep)
                    except Exception as exc:
                        logger.warning(
                            "Peer [%s] relay reservation at %s failed: %s",
                            self._peer_id,
                            ep,
                            exc,
                        )

                if dht is not None and (self.config.bootstrap_addrs or self.config.relay_addrs):
                    try:
                        await dht.peer_routing.find_closest_peers_network(
                            host.get_id().to_bytes(), count=20
                        )
                    except Exception as exc:
                        logger.debug("Initial DHT peer discovery skipped/failed: %s", exc)

                logger.info(
                    "P2PNode [%s] started role=%s addrs=%s relayed=%s",
                    self._peer_id,
                    self.config.role,
                    self._listen_addrs,
                    self._relayed_addrs,
                )
                try:
                    yield self
                finally:
                    self._host = None
                    self._dht = None
                    self._relay_protocol = None
                    self._circuit_transport = None
                    self._dcutr = None
                    self._autonat = None
                    self._nursery = None

        self._runner.start(_lifecycle, startup_timeout=startup_timeout)

    def stop(self, timeout: float = 5.0) -> None:
        """Stop the py-libp2p host and terminate the Trio runner thread."""
        self._runner.stop(timeout=timeout)
        self._listen_addrs = []
        self._relayed_addrs = []

    def connect_peer(
        self,
        multiaddr_str: str,
        add_to_dht: bool = True,
        timeout: float = 15.0,
    ) -> str:
        """Connect to a direct or /p2p-circuit multiaddr and return target peer_id."""
        pid = self._runner.run(
            self._connect_multiaddr_async,
            multiaddr_str,
            add_to_dht,
            timeout=timeout,
        )
        return str(pid)

    def reserve_relay(self, relay_multiaddr: str, timeout: float = 15.0) -> str:
        """Reserve a Circuit Relay v2 slot on a relay node after startup."""
        return self._runner.run(
            self._reserve_relay_async,
            relay_multiaddr,
            timeout=timeout,
        )

    def _collect_peer_addrs_locked(self, pid: ID, extra_addrs: Optional[Sequence[str]] = None) -> List[str]:
        assert self._host is not None
        pid_str = str(pid)
        raw: List[str] = [a for a in (extra_addrs or []) if not _is_wildcard_multiaddr(a)]
        try:
            for ma in self._host.get_peerstore().addrs(pid):
                s = str(ma)
                if _is_wildcard_multiaddr(s):
                    continue
                if f"/p2p/{pid_str}" not in s:
                    s = f"{s}/p2p/{pid_str}"
                raw.append(s)
        except Exception:
            pass
        return raw

    async def _ensure_connected_async(
        self,
        pid: ID,
        target_addrs: Optional[Sequence[str]] = None,
    ) -> None:
        assert self._host is not None
        if self._has_live_connection(self._host, pid):
            return

        candidate_strs = self._collect_peer_addrs_locked(pid, extra_addrs=target_addrs)
        if not candidate_strs and self._dht is not None:
            try:
                pinfo = await self._dht.find_peer(pid)
                if pinfo is not None:
                    for ma in pinfo.addrs:
                        s = str(ma)
                        if _is_wildcard_multiaddr(s):
                            continue
                        if f"/p2p/{pid}" not in s:
                            s = f"{s}/p2p/{pid}"
                        candidate_strs.append(s)
            except Exception:
                pass

        # Deduplicate while ordering direct multiaddrs before /p2p-circuit fallbacks
        direct_addrs: List[str] = []
        circuit_addrs: List[str] = []
        seen = set()
        for s in candidate_strs:
            s_clean = (s or "").strip()
            if not s_clean or s_clean in seen:
                continue
            seen.add(s_clean)
            if "/p2p-circuit" in s_clean:
                circuit_addrs.append(s_clean)
            else:
                direct_addrs.append(s_clean)

        last_exc: Optional[Exception] = None
        for addr_str in direct_addrs + circuit_addrs:
            try:
                await self._connect_multiaddr_async(addr_str, add_to_dht=False)
                if self._has_live_connection(self._host, pid):
                    return
            except Exception as exc:
                last_exc = exc

        if last_exc is not None:
            raise P2PRpcError("UNAVAILABLE", f"Failed dialing peer {pid}: {last_exc}") from last_exc
        raise P2PRpcError("UNAVAILABLE", f"No reachable multiaddrs for peer {pid}")

    async def _disconnect_quietly(self, pid: ID) -> None:
        if self._host is None:
            return
        with trio.CancelScope(shield=True):
            try:
                await self._host.disconnect(pid)
            except Exception:
                pass

    async def _rpc_call_async(
        self,
        target_peer_id: str,
        method: str,
        payload: bytes,
        target_addrs: Optional[Sequence[str]] = None,
    ) -> bytes:
        assert self._host is not None
        pid = ID.from_string(target_peer_id)

        last_exc: Optional[Exception] = None
        for attempt in range(2):
            was_connected = self._has_live_connection(self._host, pid)
            await self._ensure_connected_async(pid, target_addrs=target_addrs)

            try:
                stream = await self._host.new_stream(pid, [self.config.rpc_protocol])
            except Exception as exc:
                last_exc = exc
                if "protocol not supported" in str(exc).lower():
                    raise P2PRpcError(
                        "UNAVAILABLE", f"new_stream failed to {target_peer_id}: {exc}"
                    ) from exc
                await self._disconnect_quietly(pid)
                if was_connected and attempt == 0:
                    continue
                raise P2PRpcError("UNAVAILABLE", f"new_stream failed to {target_peer_id}: {exc}") from exc

            try:
                req_frame = storage_pb2.RpcFrame(
                    method=method,
                    payload=payload,
                    is_end=True,
                )
                await write_frame(stream, req_frame, max_bytes=self.config.max_frame_bytes)
                resp_frame = await read_frame(stream, max_bytes=self.config.max_frame_bytes)
                if resp_frame.error_code:
                    raise P2PRpcError(resp_frame.error_code, resp_frame.error)
                return resp_frame.payload
            except P2PRpcError:
                raise
            except Exception as exc:
                last_exc = exc
                await self._disconnect_quietly(pid)
                if was_connected and attempt == 0:
                    continue
                raise P2PRpcError(
                    "UNAVAILABLE", f"RPC '{method}' to {target_peer_id} failed: {exc}"
                ) from exc
            finally:
                with trio.CancelScope(shield=True):
                    try:
                        await stream.close()
                    except Exception:
                        pass

        raise P2PRpcError(
            "UNAVAILABLE", f"RPC '{method}' to {target_peer_id} failed: {last_exc}"
        )

    def rpc_call(
        self,
        target_peer_id: str,
        method: str,
        payload: bytes,
        target_addrs: Optional[Sequence[str]] = None,
        timeout: float = 30.0,
    ) -> bytes:
        """Invoke a framed unary RPC over py-libp2p to target_peer_id."""
        return self._runner.run(
            self._rpc_call_async,
            target_peer_id,
            method,
            payload,
            target_addrs,
            timeout=timeout,
        )

    def rpc_call_first_k(
        self,
        targets: Sequence[Tuple[str, Sequence[str], bytes]],
        method: str,
        k: int,
        validate_fn: Callable[[int, bytes], Optional[R]],
        per_call_timeout: float = 10.0,
        overall_timeout: Optional[float] = None,
    ) -> List[R]:
        """Fan out RPC calls concurrently and return as soon as k valid results arrive.

        Prioritizes targets with live Swarm connections so dead peers do not need
        to be dialed when k live peers already satisfy quorum, and avoids cancelling
        in-flight TLS/Yamux relay dials mid-write.
        """
        if k <= 0 or not targets:
            return []

        async def _fanout() -> List[R]:
            assert self._host is not None
            assert self._nursery is not None
            results: List[R] = []
            finished = [False]

            async def _run_batch(
                batch: Sequence[Tuple[int, str, Sequence[str], bytes]],
                batch_timeout: float,
            ) -> None:
                if not batch or len(results) >= k:
                    return
                done_event = trio.Event()
                remaining = [len(batch)]

                async def _worker(
                    idx: int,
                    peer_id: str,
                    addrs: Sequence[str],
                    req_payload: bytes,
                ) -> None:
                    try:
                        with trio.move_on_after(per_call_timeout):
                            try:
                                resp_bytes = await self._rpc_call_async(
                                    peer_id,
                                    method,
                                    req_payload,
                                    target_addrs=addrs,
                                )
                            except Exception as exc:
                                logger.debug(
                                    "rpc_call_first_k(%s) target %s failed: %s",
                                    method,
                                    peer_id,
                                    exc,
                                )
                                return

                            if finished[0] or len(results) >= k:
                                return
                            validated = validate_fn(idx, resp_bytes)
                            if not finished[0] and validated is not None and len(results) < k:
                                results.append(validated)
                                if len(results) >= k:
                                    done_event.set()
                    finally:
                        remaining[0] -= 1
                        if remaining[0] <= 0:
                            done_event.set()

                for idx, peer_id, addrs, req_payload in batch:
                    self._nursery.start_soon(_worker, idx, peer_id, addrs, req_payload)

                with trio.move_on_after(batch_timeout):
                    await done_event.wait()

            connected_batch: List[Tuple[int, str, Sequence[str], bytes]] = []
            disconnected_batch: List[Tuple[int, str, Sequence[str], bytes]] = []
            for idx, (peer_id, addrs, req_payload) in enumerate(targets):
                is_live = False
                try:
                    is_live = self._has_live_connection(self._host, ID.from_string(peer_id))
                except Exception:
                    is_live = False
                entry = (idx, peer_id, addrs, req_payload)
                if is_live:
                    connected_batch.append(entry)
                else:
                    disconnected_batch.append(entry)

            try:
                if len(connected_batch) >= k:
                    await _run_batch(connected_batch, per_call_timeout)
                    if len(results) < k and disconnected_batch:
                        await _run_batch(disconnected_batch, per_call_timeout)
                else:
                    await _run_batch(connected_batch + disconnected_batch, per_call_timeout)
                return list(results)
            finally:
                finished[0] = True

        timeout = overall_timeout if overall_timeout is not None else (per_call_timeout + 5.0)
        return self._runner.run(_fanout, timeout=timeout)

    def get_peer_addrs(self, peer_id: str) -> List[str]:
        """Return known multiaddrs (with /p2p/<peer_id>) from peerstore."""
        if not self.is_running:
            return []

        async def _addrs() -> List[str]:
            assert self._host is not None
            pid = ID.from_string(peer_id)
            return list(dict.fromkeys(self._collect_peer_addrs_locked(pid)))

        return self._runner.run(_addrs, timeout=5.0)

    def _iter_storage_peer_ids_locked(self, target_proto: str) -> List[ID]:
        assert self._host is not None
        candidates: List[ID] = []
        if self._dht is not None:
            candidates.extend(self._dht.routing_table.get_peer_ids())
        candidates.extend(self._host.get_connected_peers())

        out: List[ID] = []
        seen = set()
        peerstore = self._host.get_peerstore()
        for pid in candidates:
            pid_str = str(pid)
            if pid_str == self._peer_id or pid_str in seen:
                continue
            seen.add(pid_str)
            try:
                protos = peerstore.get_protocols(pid)
                if protos and target_proto not in protos:
                    continue
            except Exception:
                pass
            out.append(pid)
        return out

    def is_storage_peer(self, peer_id: str, protocol: Optional[str] = None) -> bool:
        """Return False if peer_id is identified and lacks target protocol; True otherwise."""
        if not self.is_running or not peer_id or peer_id == self._peer_id:
            return False
        target_proto = protocol or self.config.rpc_protocol

        async def _check() -> bool:
            assert self._host is not None
            try:
                protos = self._host.get_peerstore().get_protocols(ID.from_string(peer_id))
                if protos and target_proto not in protos:
                    return False
            except Exception:
                pass
            return True

        return self._runner.run(_check, timeout=5.0)

    def known_storage_peers(self, protocol: Optional[str] = None) -> List[str]:
        """Return peer IDs from routing table & live conns excluding non-storage peers."""
        if not self.is_running:
            return []
        target_proto = protocol or self.config.rpc_protocol

        async def _peers() -> List[str]:
            return [str(pid) for pid in self._iter_storage_peer_ids_locked(target_proto)]

        return self._runner.run(_peers, timeout=5.0)

    def known_storage_peer_addrs(
        self, protocol: Optional[str] = None
    ) -> List[Tuple[str, List[str]]]:
        """Return (peer_id, multiaddrs) pairs for known storage peers in a single Trio hop."""
        if not self.is_running:
            return []
        target_proto = protocol or self.config.rpc_protocol

        async def _peer_addrs() -> List[Tuple[str, List[str]]]:
            out: List[Tuple[str, List[str]]] = []
            for pid in self._iter_storage_peer_ids_locked(target_proto):
                addrs = list(dict.fromkeys(self._collect_peer_addrs_locked(pid)))
                out.append((str(pid), addrs))
            return out

        return self._runner.run(_peer_addrs, timeout=5.0)

    def has_live_connection(self, peer_id: str) -> bool:
        """Return True if this node currently holds a non-closed Swarm connection to peer_id."""
        if not self.is_running or not peer_id:
            return False

        async def _check_conn() -> bool:
            assert self._host is not None
            return self._has_live_connection(self._host, ID.from_string(peer_id))

        try:
            return bool(self._runner.run(_check_conn, timeout=5.0))
        except Exception:
            return False

    def has_live_storage_connection(
        self, peer_id: str, protocol: Optional[str] = None
    ) -> bool:
        """Return True iff peer_id has a live Swarm connection AND explicitly advertises target protocol."""
        if not self.is_running or not peer_id:
            return False
        target_proto = protocol or self.config.rpc_protocol

        async def _check() -> bool:
            assert self._host is not None
            pid = ID.from_string(peer_id)
            if not self._has_live_connection(self._host, pid):
                return False
            try:
                protos = self._host.get_peerstore().get_protocols(pid)
            except Exception:
                return False
            return bool(protos and target_proto in protos)

        try:
            return bool(self._runner.run(_check, timeout=5.0))
        except Exception:
            return False

    def known_storage_peers_detail(
        self, protocol: Optional[str] = None
    ) -> List[Tuple[str, List[str], bool]]:
        """Return (peer_id, multiaddrs, is_live_storage) tuples for known storage peers."""
        if not self.is_running:
            return []
        target_proto = protocol or self.config.rpc_protocol

        async def _detail() -> List[Tuple[str, List[str], bool]]:
            assert self._host is not None
            peerstore = self._host.get_peerstore()
            out: List[Tuple[str, List[str], bool]] = []
            for pid in self._iter_storage_peer_ids_locked(target_proto):
                addrs = list(dict.fromkeys(self._collect_peer_addrs_locked(pid)))
                try:
                    protos = peerstore.get_protocols(pid)
                except Exception:
                    protos = None
                is_live_storage = self._has_live_connection(self._host, pid) and bool(
                    protos and target_proto in protos
                )
                out.append((str(pid), addrs, is_live_storage))
            return out

        return self._runner.run(_detail, timeout=5.0)

    def export_known_peer_addrs(self) -> List[str]:
        """Return reachable multiaddrs for known storage-capable peers for disk persistence."""
        if not self.is_running:
            return []

        async def _export() -> List[str]:
            out: List[str] = []
            seen_addrs = set()
            for pid in self._iter_storage_peer_ids_locked(self.config.rpc_protocol):
                for addr in self._collect_peer_addrs_locked(pid):
                    if addr not in seen_addrs:
                        seen_addrs.add(addr)
                        out.append(addr)
            return out

        return self._runner.run(_export, timeout=5.0)

    def dht_local_get(self, key: str) -> Optional[bytes]:
        """Return locally stored KadDHT value if present and unexpired."""
        if self._dht is None or not self.is_running:
            return None

        async def _local_get() -> Optional[bytes]:
            assert self._dht is not None
            rec = self._dht.value_store.get(key.encode("utf-8"))
            return rec.value if rec is not None else None

        return self._runner.run(_local_get, timeout=5.0)

    def dht_refresh_and_republish(self, timeout: float = 15.0) -> None:
        """Refresh KadDHT routing table and push unexpired local records to neighbors."""
        if self._dht is None or not self.is_running:
            return

        async def _maint() -> None:
            assert self._dht is not None
            await self._dht.refresh_routing_table()
            now = time.time()
            records = list(self._dht.value_store.store.items())
            for key_bytes, (record, validity) in records:
                if validity is not None and validity > 0 and validity <= now:
                    continue
                target_key = make_dht_target_key(key_bytes)
                closest = await self._dht.peer_routing.find_closest_peers_network(
                    target_key, count=20
                )
                candidates = list(
                    dict.fromkeys(
                        list(closest) + list(self._dht.routing_table.get_peer_ids())
                    )
                )
                for pid in candidates:
                    if str(pid) == self._peer_id:
                        continue
                    try:
                        await self._dht.value_store._store_at_peer(
                            pid, key_bytes, record.value, record=record
                        )
                    except Exception as exc:
                        logger.debug("Republish to %s failed: %s", pid, exc)

        self._runner.run(_maint, timeout=timeout)

    def dht_put_value(self, key: str, value: bytes, timeout: float = 15.0) -> None:
        """Store a validated namespaced record into KadDHT."""
        if self._dht is None:
            raise RuntimeError("KadDHT is disabled on this P2PNode")

        async def _put() -> None:
            assert self._dht is not None
            await self._dht.put_value(key, value)

        self._runner.run(_put, timeout=timeout)

    def dht_get_value(
        self, key: str, quorum: int = 1, timeout: float = 15.0
    ) -> Optional[bytes]:
        """Retrieve a namespaced record from KadDHT.

        Defaults to quorum=1 so KadDHT.get_value() returns and cancels
        outstanding dials to blackholed/offline peers as soon as a valid
        record is received.
        """
        if self._dht is None:
            raise RuntimeError("KadDHT is disabled on this P2PNode")

        async def _get() -> Optional[bytes]:
            assert self._dht is not None
            return await self._dht.get_value(key, quorum=quorum)

        return self._runner.run(_get, timeout=timeout)

    def dht_find_closest_peers(
        self, target_key: bytes, count: int = 20, timeout: float = 15.0
    ) -> List[str]:
        """Find closest DHT server peer IDs to target_key."""
        if self._dht is None:
            raise RuntimeError("KadDHT is disabled on this P2PNode")

        async def _find() -> List[str]:
            assert self._dht is not None
            peers = await self._dht.peer_routing.find_closest_peers_network(
                target_key, count=count
            )
            return [str(p) for p in peers]

        return self._runner.run(_find, timeout=timeout)

    def dht_find_peer(self, peer_id: str, timeout: float = 10.0) -> List[str]:
        """Resolve multiaddrs for peer_id via KadDHT peer routing."""
        if self._dht is None:
            return []

        async def _find_peer() -> List[str]:
            assert self._dht is not None
            pinfo = await self._dht.find_peer(ID.from_string(peer_id))
            if pinfo is None:
                return []
            return [
                f"{ma}/p2p/{peer_id}" if f"/p2p/{peer_id}" not in str(ma) else str(ma)
                for ma in pinfo.addrs
                if not _is_wildcard_multiaddr(str(ma))
            ]

        return self._runner.run(_find_peer, timeout=timeout)

    def dht_routing_table_peers(self) -> List[str]:
        """Return peer IDs currently stored in this node's KadDHT routing table."""
        if self._dht is None:
            return []

        async def _rt() -> List[str]:
            assert self._dht is not None
            return [str(p) for p in self._dht.routing_table.get_peer_ids()]

        return self._runner.run(_rt, timeout=5.0)

    def connected_peers(self) -> List[str]:
        """Return peer IDs currently connected at the libp2p Swarm layer."""
        if not self.is_running:
            return []

        async def _conns() -> List[str]:
            assert self._host is not None
            return [str(p) for p in self._host.get_connected_peers()]

        return self._runner.run(_conns, timeout=5.0)


class P2PRelayServer(P2PNode):
    """Public py-libp2p Circuit Relay v2 + Bootstrap + AutoNAT server."""

    def __init__(
        self,
        listen_host: str = "0.0.0.0",
        listen_port: int = 4001,
        advertise_host: Optional[str] = None,
        key_path: Optional[Path] = None,
        relay_limits: Optional[RelayLimits] = None,
        psk: Optional[str] = None,
        enable_dht: bool = False,
        dht_max_peers_per_subnet: int = DEFAULT_DHT_MAX_PEERS_PER_SUBNET,
    ) -> None:
        super().__init__(
            P2PNodeConfig(
                role="relay",
                listen_host=listen_host,
                listen_port=listen_port,
                advertise_host=advertise_host,
                key_path=key_path,
                psk=psk,
                enable_dht=enable_dht,
                dht_max_peers_per_subnet=dht_max_peers_per_subnet,
                enable_relay_hop=True,
                enable_relay_client=True,
                enable_dcutr=True,
                enable_autonat=True,
                relay_limits=relay_limits or default_relay_limits(),
                enable_rpc_server=False,
            )
        )
