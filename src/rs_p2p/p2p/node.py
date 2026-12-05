"""Core py-libp2p node hosting TLS 1.3, Circuit Relay v2, DCUtR, AutoNAT, KadDHT, and RpcFrame RPCs."""

from __future__ import annotations

from contextlib import AsyncExitStack, asynccontextmanager
from dataclasses import dataclass, field
import logging
from pathlib import Path
import threading
from typing import Any, Callable, Dict, List, Optional, Sequence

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
    listen_host: str = "127.0.0.1"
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
    max_frame_bytes: int = P2P_MAX_FRAME_BYTES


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

    def register_rpc_handler(self, method: str, handler: RpcHandler) -> None:
        with self._handlers_lock:
            self._rpc_handlers[method] = handler

    def _build_listen_maddrs(self) -> List[multiaddr.Multiaddr]:
        if self.config.role == "active" and self.config.listen_port < 0:
            return []
        if self.config.listen_port < 0:
            return []
        return [
            multiaddr.Multiaddr(
                f"/ip4/{self.config.listen_host}/tcp/{int(self.config.listen_port)}"
            )
        ]

    def _build_relay_roles(self) -> RelayRole:
        roles = RelayRole.STOP
        if self.config.enable_relay_client:
            roles |= RelayRole.CLIENT
        if self.config.enable_relay_hop or self.config.role == "relay":
            roles |= RelayRole.HOP
        return roles

    def _compute_advertised_listen_addrs(self, host: Any) -> List[str]:
        raw_addrs = [str(a) for a in host.get_addrs()]
        adv = (self.config.advertise_host or "").strip()
        if not adv or adv == self.config.listen_host:
            return raw_addrs
        src_prefix = f"/ip4/{self.config.listen_host}/"
        dst_prefix = f"/ip4/{adv}/"
        return [a.replace(src_prefix, dst_prefix, 1) for a in raw_addrs]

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
            try:
                await stream.close()
            except Exception:
                pass

    def _has_live_connection(self, host: Any, pid: ID) -> bool:
        try:
            conns = host.get_network().connections.get(pid)
            return bool(conns)
        except Exception:
            return False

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
                await self._host.connect(relay_pinfo)
            self._host.get_peerstore().add_addrs(target_id, [ma], ttl=3600)
            if not self._has_live_connection(self._host, target_id):
                await self._circuit_transport.dial(ma)
        else:
            pinfo = info_from_p2p_addr(ma)
            target_id = pinfo.peer_id
            if not self._has_live_connection(self._host, target_id):
                await self._host.connect(pinfo)

        if add_to_dht and self._dht is not None and str(target_id) != self._peer_id:
            await self._wait_for_identify_protocols(self._host, target_id)
            await self._dht.add_peer(target_id)
        return target_id

    async def _reserve_relay_async(self, relay_addr_str: str) -> str:
        assert self._host is not None
        assert self._circuit_transport is not None
        assert self._nursery is not None

        relay_ma = multiaddr.Multiaddr(relay_addr_str)
        relay_pinfo = info_from_p2p_addr(relay_ma)
        if not self._has_live_connection(self._host, relay_pinfo.peer_id):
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

        circuit_addr = f"{relay_addr_str}/p2p-circuit/p2p/{self._peer_id}"
        if circuit_addr not in self._relayed_addrs:
            self._relayed_addrs.append(circuit_addr)
        return circuit_addr

    def start(self, startup_timeout: float = 20.0) -> None:
        """Start the py-libp2p host and background services inside a Trio thread."""
        if self.is_running:
            return

        @asynccontextmanager
        async def _lifecycle(nursery: trio.Nursery):
            kp = load_or_create_keypair(self.config.key_path)
            sec_opt = {TLS_PROTOCOL_ID: TLSTransport(libp2p_keypair=kp)}
            host = libp2p.new_host(
                key_pair=kp,
                sec_opt=sec_opt,
                psk=self.config.psk,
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
            relay_protocol = CircuitV2Protocol(host, limits=limits, allow_hop=allow_hop)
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

                # Trigger initial DHT table fill so SERVER peers learn neighbors beyond bootstrap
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

    async def _ensure_connected_async(
        self,
        pid: ID,
        target_addrs: Optional[Sequence[str]] = None,
    ) -> None:
        assert self._host is not None
        if self._has_live_connection(self._host, pid):
            return

        candidate_strs: List[str] = list(target_addrs or [])
        try:
            stored = self._host.get_peerstore().addrs(pid)
            for ma in stored:
                s = str(ma)
                if f"/p2p/{pid}" not in s:
                    s = f"{s}/p2p/{pid}"
                candidate_strs.append(s)
        except Exception:
            pass

        if not candidate_strs and self._dht is not None:
            try:
                pinfo = await self._dht.find_peer(pid)
                if pinfo is not None:
                    for ma in pinfo.addrs:
                        s = str(ma)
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

    async def _rpc_call_async(
        self,
        target_peer_id: str,
        method: str,
        payload: bytes,
        target_addrs: Optional[Sequence[str]] = None,
    ) -> bytes:
        assert self._host is not None
        pid = ID.from_string(target_peer_id)
        await self._ensure_connected_async(pid, target_addrs=target_addrs)

        try:
            stream = await self._host.new_stream(pid, [self.config.rpc_protocol])
        except Exception as exc:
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
        finally:
            try:
                await stream.close()
            except Exception:
                pass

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

    def dht_put_value(self, key: str, value: bytes, timeout: float = 15.0) -> None:
        """Store a validated namespaced record into KadDHT."""
        if self._dht is None:
            raise RuntimeError("KadDHT is disabled on this P2PNode")

        async def _put() -> None:
            assert self._dht is not None
            await self._dht.put_value(key, value)

        self._runner.run(_put, timeout=timeout)

    def dht_get_value(
        self, key: str, quorum: int = 0, timeout: float = 15.0
    ) -> Optional[bytes]:
        """Retrieve a namespaced record from KadDHT."""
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
            )
        )
