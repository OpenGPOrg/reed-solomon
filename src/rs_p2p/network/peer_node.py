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
    DEFAULT_P2P_PORT,
    DHT_REFRESH_INTERVAL_SEC,
    DHT_REPUBLISH_INTERVAL_SEC,
    NS_STORAGE_INDEX,
    VOLUNTEER_STORAGE_DIR,
)
from ..p2p import P2PNode, P2PNodeConfig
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
        enable_random_walk: bool = False,
    ) -> None:
        self.node_id_str = node_id_str
        self.host = host
        self.advertise_host = advertise_host or host
        self._configured_port = int(port)
        self.max_workers = int(max_workers)
        self.refresh_interval = float(refresh_interval)
        self.republish_interval = float(republish_interval)
        self._default_relay_addrs = [
            r.strip() for r in (relay_addrs or []) if r and r.strip()
        ]
        self.psk = psk
        self.max_peers_per_subnet = int(max_peers_per_subnet)
        self.enable_dcutr = bool(enable_dcutr)
        self.enable_autonat = bool(enable_autonat)
        self.enable_random_walk = bool(enable_random_walk)

        if self.advertise_host in ("0.0.0.0", "::"):
            logger.warning(
                "Peer [%s] advertising unspecified address %s:%d. "
                "Pass a reachable LAN IP via --host or --advertise-host for multi-machine clusters.",
                self.node_id_str,
                self.advertise_host,
                self._configured_port,
            )

        self.storage_dir = Path(storage_dir or (VOLUNTEER_STORAGE_DIR / node_id_str))
        self.storage = DiskStorage(self.storage_dir, node_id=node_id_str)
        self.storage_servicer = StorageServicer(self.storage)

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
                return [str(x).strip() for x in data if isinstance(x, str) and x.strip()]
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
                self.p2p.dht_refresh_and_republish(timeout=15.0)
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

        explicit_seeds = [s.strip() for s in (seed_endpoints or []) if s and s.strip()]
        persisted_peers = self._load_known_peers()
        bootstrap_addrs = list(dict.fromkeys(explicit_seeds + persisted_peers))

        relays = list(
            dict.fromkeys(
                [r.strip() for r in (relay_addrs or self._default_relay_addrs) if r and r.strip()]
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
            enable_rpc_server=True,
        )
        self.p2p = P2PNode(cfg)
        self.storage_servicer.register_handlers(self.p2p)
        self.p2p.start()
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
