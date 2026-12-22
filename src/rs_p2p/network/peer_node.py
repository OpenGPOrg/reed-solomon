"""Passive Volunteer Peer Server over py-libp2p (TLS 1.3, Relay v2, DCUtR, KadDHT)."""

from __future__ import annotations

import json
import logging
import os
from pathlib import Path
import tempfile
import threading
import time
from typing import List, Optional, Sequence

from ..config import (
    DEFAULT_DHT_MAX_PEERS_PER_SUBNET,
    DEFAULT_DHT_TIMEOUT_SEC,
    DEFAULT_ENABLE_QUIC,
    DEFAULT_P2P_PORT,
    DEFAULT_STARTUP_TIMEOUT_SEC,
    DEFAULT_STORE_CHUNK_TIMEOUT_SEC,
    DHT_REFRESH_INTERVAL_SEC,
    DHT_REPUBLISH_INTERVAL_SEC,
    NS_STORAGE_INDEX,
    VOLUNTEER_STORAGE_DIR,
)
from ..p2p import P2PNode, P2PNodeConfig, normalize_multiaddr, parse_host_proto
from ..storage.disk import DiskStorage
from .services import StorageServicer

logger = logging.getLogger("PassivePeerServer")


def _atomic_write_json(path: Path, payload: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path: Optional[Path] = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            dir=path.parent,
            prefix=f".{path.stem}.",
            suffix=".tmp",
            delete=False,
        ) as tmp:
            tmp_path = Path(tmp.name)
            json.dump(payload, tmp, indent=2)
            tmp.flush()
        os.replace(tmp_path, path)
    except Exception:
        if tmp_path is not None and tmp_path.exists():
            try:
                tmp_path.unlink()
            except OSError:
                pass
        raise


class PassivePeerServer:
    """Unified Passive Volunteer Node serving py-libp2p storage and KadDHT Server Mode."""

    def __init__(
        self,
        node_id_str: str,
        host: str = "127.0.0.1",
        port: int = DEFAULT_P2P_PORT,
        storage_dir: Optional[Path | str] = None,
        max_workers: int = 16,
        advertise_host: Optional[str] = None,
        refresh_interval: float = DHT_REFRESH_INTERVAL_SEC,
        republish_interval: float = DHT_REPUBLISH_INTERVAL_SEC,
        relay_addrs: Optional[Sequence[str]] = None,
        psk: Optional[str] = None,
        max_peers_per_subnet: int = DEFAULT_DHT_MAX_PEERS_PER_SUBNET,
        enable_dcutr: bool = True,
        enable_autonat: bool = True,
        enable_quic: bool = DEFAULT_ENABLE_QUIC,
        enable_random_walk: bool = False,
        rpc_timeout: float = DEFAULT_STORE_CHUNK_TIMEOUT_SEC,
        dht_timeout: float = DEFAULT_DHT_TIMEOUT_SEC,
        startup_timeout: float = DEFAULT_STARTUP_TIMEOUT_SEC,
    ) -> None:
        self.node_id_str = node_id_str
        self._configured_port = int(port)
        self.max_workers = int(max_workers)
        self.refresh_interval = float(refresh_interval)
        self.republish_interval = float(republish_interval)
        self.psk = psk
        self.max_peers_per_subnet = int(max_peers_per_subnet)
        self.enable_dcutr = bool(enable_dcutr)
        self.enable_autonat = bool(enable_autonat)
        self.enable_quic = bool(enable_quic)
        self.enable_random_walk = bool(enable_random_walk)
        self.rpc_timeout = float(rpc_timeout)
        self.dht_timeout = float(dht_timeout)
        self.startup_timeout = float(startup_timeout)

        self._default_relay_addrs = [
            normalize_multiaddr(r, require_peer_id=True)
            for r in (relay_addrs or [])
            if r and r.strip()
        ]

        if self._configured_port >= 0:
            listen_proto, listen_ip = parse_host_proto(host, allow_dns=False)
            self.host = listen_ip
            if advertise_host and advertise_host.strip():
                adv_proto, adv_val = parse_host_proto(advertise_host, allow_dns=True)
                self.advertise_host = adv_val
                if listen_proto == "ip4" and listen_ip != "0.0.0.0" and adv_proto == "ip6":
                    raise ValueError(
                        f"Cannot advertise IPv6 address '{adv_val}' while listening on "
                        f"IPv4-only host '{listen_ip}'; pass --host :: or --host {adv_val}."
                    )
                if listen_proto == "ip6" and listen_ip != "::" and adv_proto == "ip4":
                    raise ValueError(
                        f"Cannot advertise IPv4 address '{adv_val}' while listening on "
                        f"IPv6-only host '{listen_ip}'; pass --host 0.0.0.0, --host ::, "
                        "or an IPv4 --host."
                    )
            else:
                self.advertise_host = listen_ip

            if self.advertise_host in ("0.0.0.0", "::") and not self._default_relay_addrs:
                addr_fmt = (
                    f"[{self.advertise_host}]:{self._configured_port}"
                    if ":" in self.advertise_host
                    else f"{self.advertise_host}:{self._configured_port}"
                )
                logger.warning(
                    "Peer [%s] advertising unspecified address %s. "
                    "Pass a reachable LAN/WAN IPv4 or IPv6 address via --host or "
                    "--advertise-host for multi-machine clusters.",
                    self.node_id_str,
                    addr_fmt,
                )
        else:
            self.host = host
            self.advertise_host = advertise_host or host

        self.storage_dir = Path(storage_dir or (VOLUNTEER_STORAGE_DIR / node_id_str))
        self.storage = DiskStorage(self.storage_dir, node_id=node_id_str)
        self.storage_servicer = StorageServicer(
            self.storage,
            chunk_timeout=self.rpc_timeout,
            dht_timeout=self.dht_timeout,
        )

        self.p2p: Optional[P2PNode] = None
        self._is_running = False
        self._stop_event = threading.Event()
        self._maint_thread: Optional[threading.Thread] = None

    @property
    def port(self) -> int:
        if self.p2p is not None and self.p2p.is_running:
            bound = self.p2p.bound_tcp_port
            if bound > 0:
                return bound
        return self._configured_port

    @property
    def peer_id(self) -> str:
        return self.p2p.peer_id if self.p2p is not None else ""

    @property
    def listen_addrs(self) -> List[str]:
        return self.p2p.listen_addrs if self.p2p is not None else []

    @property
    def relayed_addrs(self) -> List[str]:
        return self.p2p.relayed_addrs if self.p2p is not None else []

    @property
    def all_addrs(self) -> List[str]:
        return self.p2p.all_addrs if self.p2p is not None else []

    @property
    def primary_addr(self) -> str:
        return self.p2p.primary_addr if self.p2p is not None else ""

    @property
    def _known_peers_path(self) -> Path:
        return self.storage_dir / "known_peers.json"

    def _load_known_peers(self) -> List[str]:
        path = self._known_peers_path
        if not path.is_file():
            return []
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
            if isinstance(data, list):
                out: List[str] = []
                for x in data:
                    if not isinstance(x, str) or not x.strip():
                        continue
                    try:
                        out.append(normalize_multiaddr(x, require_peer_id=True))
                    except ValueError as exc:
                        logger.warning(
                            "[%s] Skipping invalid known peer multiaddr in %s: %s",
                            self.node_id_str,
                            path,
                            exc,
                        )
                return out
        except Exception as exc:
            logger.warning("Failed loading %s: %s", path, exc)
        return []

    def _save_known_peers(self) -> None:
        if self.p2p is None or not self.p2p.is_running:
            return
        try:
            addrs = self.p2p.export_known_peer_addrs()
            _atomic_write_json(self._known_peers_path, addrs)
        except Exception as exc:
            logger.debug("[%s] Failed saving known_peers.json: %s", self.node_id_str, exc)

    def dht_local_get_manifest(self, checkpoint_id: str) -> Optional[bytes]:
        """Return locally stored checkpoint manifest bytes from KadDHT if unexpired."""
        if self.p2p is None or not self.p2p.is_running:
            return None
        return self.p2p.dht_local_get(f"/{NS_STORAGE_INDEX}/{checkpoint_id}")

    def _maintenance_loop(self) -> None:
        intervals = [x for x in (self.refresh_interval, self.republish_interval) if x > 0]
        if not intervals:
            return
        period = max(0.05, min(intervals))

        while not self._stop_event.wait(timeout=period):
            if self.p2p is None or not self.p2p.is_running:
                break
            try:
                self.p2p.ensure_relay_reservations(timeout=self.dht_timeout)
                self.p2p.dht_refresh_and_republish(timeout=self.dht_timeout)
                self._save_known_peers()
            except Exception as exc:
                logger.debug("[%s] DHT maintenance error: %s", self.node_id_str, exc)

    def start(
        self,
        seed_endpoints: Optional[List[str]] = None,
        relay_addrs: Optional[Sequence[str]] = None,
    ) -> None:
        """Start py-libp2p host, restore persisted DHT state, and join the passive overlay."""
        if self._is_running:
            return

        explicit_seeds = [
            normalize_multiaddr(s, require_peer_id=True)
            for s in (seed_endpoints or [])
            if s and s.strip()
        ]
        persisted_peers = self._load_known_peers()
        bootstrap_addrs = list(dict.fromkeys(explicit_seeds + persisted_peers))

        relays = list(
            dict.fromkeys(
                [
                    normalize_multiaddr(r, require_peer_id=True)
                    for r in (relay_addrs or self._default_relay_addrs)
                    if r and r.strip()
                ]
            )
        )

        cfg = P2PNodeConfig(
            role="passive",
            listen_host=self.host,
            listen_port=self._configured_port,
            advertise_host=self.advertise_host,
            key_path=self.storage_dir / "peer.key",
            bootstrap_addrs=bootstrap_addrs,
            relay_addrs=relays,
            psk=self.psk,
            enable_dht=True,
            dht_persist_dir=self.storage_dir,
            dht_max_peers_per_subnet=self.max_peers_per_subnet,
            dht_enable_random_walk=self.enable_random_walk,
            enable_relay_hop=False,
            enable_relay_client=True,
            enable_dcutr=self.enable_dcutr,
            enable_autonat=self.enable_autonat,
            enable_quic=self.enable_quic,
            enable_rpc_server=True,
        )
        self.p2p = P2PNode(cfg)
        self.storage_servicer.register_handlers(self.p2p)
        self.p2p.start(startup_timeout=self.startup_timeout)
        self._is_running = True
        self._stop_event.clear()

        self._save_known_peers()
        logger.info(
            "Passive Volunteer Peer [%s] started (PeerID=%s, addrs=%s, relayed=%s)",
            self.node_id_str,
            self.peer_id,
            self.listen_addrs,
            self.relayed_addrs,
        )

        if self.refresh_interval > 0 or self.republish_interval > 0:
            self._maint_thread = threading.Thread(
                target=self._maintenance_loop,
                name=f"dht-maint-{self.node_id_str}",
                daemon=True,
            )
            self._maint_thread.start()

    def stop(self, grace: float = 2.0) -> None:
        """Stop maintenance, persist known peers, and shut down py-libp2p host."""
        if not self._is_running:
            return
        self._is_running = False
        self._stop_event.set()

        if self._maint_thread is not None and self._maint_thread.is_alive():
            self._maint_thread.join(timeout=max(1.0, float(grace)))
        self._maint_thread = None

        self._save_known_peers()
        self.storage_servicer.close()
        if self.p2p is not None:
            self.p2p.stop(timeout=max(3.0, float(grace)))
        logger.info("Peer [%s] stopped.", self.node_id_str)

    def wait_for_termination(self) -> None:
        while self._is_running and not self._stop_event.wait(timeout=0.5):
            pass
