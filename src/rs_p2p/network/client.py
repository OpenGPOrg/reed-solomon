"""Active Node P2P Client SDK (KadDHT Client Mode over py-libp2p)."""

from __future__ import annotations

import hashlib
import json
import logging
import random
import secrets
from typing import Any, Dict, List, Optional, Sequence, Tuple
import uuid

import multiaddr

from ..config import (
    DEFAULT_CONNECT_TIMEOUT_SEC,
    DEFAULT_DHT_MAX_PEERS_PER_SUBNET,
    DEFAULT_DHT_TIMEOUT_SEC,
    DEFAULT_ENABLE_QUIC,
    DEFAULT_GET_CHUNK_TIMEOUT_SEC,
    DEFAULT_K,
    DEFAULT_M,
    DEFAULT_RESTORE_TIMEOUT_SEC,
    DEFAULT_STARTUP_TIMEOUT_SEC,
    DEFAULT_STORE_CHECKPOINT_TIMEOUT_SEC,
    NS_STORAGE_INDEX,
    P2P_STORAGE_PROTOCOL,
)
from ..core.codec import RSCodec
from ..core.serializer import get_serializer
from ..p2p import (
    P2PNode,
    P2PNodeConfig,
    is_wildcard_multiaddr,
    make_dht_target_key,
    normalize_multiaddr,
)
from ..proto import storage_pb2

logger = logging.getLogger("ActiveNodeClient")


def _extract_peer_id(addr_or_id: str) -> Optional[str]:
    text = (addr_or_id or "").strip()
    if not text:
        return None
    if text.startswith("/"):
        try:
            pid = multiaddr.Multiaddr(text).get_peer_id()
            return str(pid) if pid else None
        except Exception:
            return None
    return text


class ActiveNodeClient:
    """Client-Mode SDK for Active Compute nodes to offload backups & restore directly."""

    def __init__(
        self,
        seed_endpoints: List[str],
        client_node_id: Optional[str] = None,
        relay_addrs: Optional[Sequence[str]] = None,
        psk: Optional[str] = None,
        max_peers_per_subnet: int = DEFAULT_DHT_MAX_PEERS_PER_SUBNET,
        enable_dcutr: bool = False,
        enable_quic: bool = DEFAULT_ENABLE_QUIC,
        rpc_timeout: float = DEFAULT_STORE_CHECKPOINT_TIMEOUT_SEC,
        chunk_timeout: float = DEFAULT_GET_CHUNK_TIMEOUT_SEC,
        restore_timeout: float = DEFAULT_RESTORE_TIMEOUT_SEC,
        dht_timeout: float = DEFAULT_DHT_TIMEOUT_SEC,
        connect_timeout: float = DEFAULT_CONNECT_TIMEOUT_SEC,
        startup_timeout: float = DEFAULT_STARTUP_TIMEOUT_SEC,
    ) -> None:
        self.client_node_id_str = client_node_id or f"active_{uuid.uuid4().hex[:8]}"
        self.rpc_timeout = float(rpc_timeout)
        self.chunk_timeout = float(chunk_timeout)
        self.restore_timeout = float(restore_timeout)
        self.dht_timeout = float(dht_timeout)
        self.connect_timeout = float(connect_timeout)
        self.startup_timeout = float(startup_timeout)
        self.seed_endpoints = [
            normalize_multiaddr(ep, require_peer_id=True)
            for ep in seed_endpoints
            if ep and ep.strip()
        ]
        self.relay_addrs = [
            normalize_multiaddr(r, require_peer_id=True)
            for r in (relay_addrs or [])
            if r and r.strip()
        ]

        self.p2p = P2PNode(
            P2PNodeConfig(
                role="active",
                listen_host=None,
                listen_port=-1,  # Strict Client Mode: zero inbound listening ports
                bootstrap_addrs=self.seed_endpoints,
                relay_addrs=self.relay_addrs,
                psk=psk,
                enable_dht=True,
                dht_max_peers_per_subnet=max_peers_per_subnet,
                enable_relay_hop=False,
                enable_relay_client=False,  # Outbound-only client dials /p2p-circuit without reserving inbound relay slots
                enable_dcutr=enable_dcutr,
                enable_autonat=False,
                enable_quic=enable_quic,
                enable_rpc_server=False,
            )
        )
        self.p2p.start(startup_timeout=self.startup_timeout)

    def close(self) -> None:
        self.p2p.stop()

    def _select_relay_candidates(
        self,
        prefer_passive_node: Optional[str] = None,
        force_dht_discovery: bool = False,
    ) -> List[Tuple[str, List[str]]]:
        """Return deduplicated passive storage candidates starting with optional preference."""
        candidates: List[Tuple[str, List[str]]] = []
        seen_pids = set()

        seed_addrs_by_pid: Dict[str, List[str]] = {}
        for ep in self.seed_endpoints:
            pid = _extract_peer_id(ep)
            if pid and ep.startswith("/"):
                seed_addrs_by_pid.setdefault(pid, []).append(ep)

        known_map = dict(self.p2p.known_storage_peer_addrs(protocol=P2P_STORAGE_PROTOCOL))

        if prefer_passive_node and prefer_passive_node.strip():
            pref = prefer_passive_node.strip()
            if pref.startswith("/"):
                pref = normalize_multiaddr(pref, require_peer_id=True)
            pref_pid = _extract_peer_id(pref)
            if pref_pid:
                if pref.startswith("/"):
                    pref_addrs = [pref]
                else:
                    pref_addrs = list(
                        known_map.get(pref_pid) or self.p2p.get_peer_addrs(pref_pid)
                    )
                candidates.append((pref_pid, pref_addrs))
                seen_pids.add(pref_pid)

        discovered: List[str] = []
        if force_dht_discovery or len(known_map) < 2:
            random_key = make_dht_target_key(secrets.token_bytes(32))
            try:
                discovered = self.p2p.dht_find_closest_peers(
                    random_key, count=20, timeout=self.dht_timeout
                )
            except Exception:
                discovered = []

        pool_entries: List[Tuple[str, List[str]]] = []
        for pid in discovered + list(known_map) + list(seed_addrs_by_pid):
            if not pid or pid in seen_pids:
                continue
            if pid in known_map:
                peer_addrs = list(known_map[pid])
            else:
                if not self.p2p.is_storage_peer(pid, protocol=P2P_STORAGE_PROTOCOL):
                    continue
                peer_addrs = self.p2p.get_peer_addrs(pid)
            seen_pids.add(pid)
            merged_addrs = list(dict.fromkeys(peer_addrs + seed_addrs_by_pid.get(pid, [])))
            pool_entries.append((pid, merged_addrs))

        random.shuffle(pool_entries)
        candidates.extend(pool_entries)
        return candidates

    def send_checkpoint_activations(
        self,
        activation_payload: Any,
        checkpoint_id: Optional[str] = None,
        k: int = DEFAULT_K,
        m: int = DEFAULT_M,
        serializer_name: str = "tensor",
        metadata: Optional[Dict[str, Any]] = None,
        prefer_passive_node: Optional[str] = None,
        timeout: Optional[float] = None,
    ) -> Dict[str, Any]:
        """Serialize activation locally and offload RS encoding + RAID dispersal to a passive peer."""
        if k < 1 or m < 1 or k + m > 256:
            raise ValueError(f"Invalid RS parameters k={k}, m={m}")
        rpc_timeout = self.rpc_timeout if timeout is None else float(timeout)

        chk_id = checkpoint_id or f"chk_{uuid.uuid4().hex[:12]}"
        serializer = get_serializer(serializer_name)
        serialized_bytes = serializer.serialize(activation_payload, metadata=metadata)
        metadata_json = json.dumps(metadata or {})
        if timeout is None:
            rpc_timeout = max(
                self.rpc_timeout,
                min(300.0, 60.0 + len(serialized_bytes) / (128 * 1024)),
            )

        req = storage_pb2.StoreCheckpointRequest(
            checkpoint_id=chk_id,
            serialized_payload=serialized_bytes,
            k=k,
            m=m,
            serializer_name=serializer_name,
            metadata_json=metadata_json,
        )
        req_bytes = req.SerializeToString()

        tried_pids: set[str] = set()
        failed_coordinators = 0
        max_coordinators = 3
        abort_failover = False
        last_error = "no attempts executed"
        for force_discovery in (False, True):
            if abort_failover or failed_coordinators >= max_coordinators:
                break
            if force_discovery:
                candidates = [
                    cand
                    for cand in self._select_relay_candidates(
                        prefer_passive_node=None,
                        force_dht_discovery=True,
                    )
                    if cand[0] not in tried_pids
                ]
            else:
                candidates = self._select_relay_candidates(
                    prefer_passive_node=prefer_passive_node,
                    force_dht_discovery=False,
                )

            for peer_id, addrs in candidates:
                if abort_failover or failed_coordinators >= max_coordinators:
                    break
                tried_pids.add(peer_id)
                try:
                    raw_resp = self.p2p.rpc_call(
                        peer_id,
                        "StoreCheckpoint",
                        req_bytes,
                        target_addrs=addrs,
                        timeout=rpc_timeout,
                    )
                    resp = storage_pb2.StoreCheckpointResponse.FromString(raw_resp)
                    if resp.success:
                        manifest = json.loads(resp.manifest_json)
                        logger.info(
                            "Checkpoint [%s] offloaded to passive coordinator %s (%d chunks stored).",
                            chk_id,
                            peer_id,
                            len(manifest.get("chunks", [])),
                        )
                        return manifest
                    failed_coordinators += 1
                    last_error = resp.error_message or "StoreCheckpoint returned success=False"
                    logger.warning(
                        "Passive relay %s failed storing [%s] (%d/%d): %s",
                        peer_id,
                        chk_id,
                        failed_coordinators,
                        max_coordinators,
                        last_error,
                    )
                    if force_discovery and "Insufficient distinct peers" in last_error:
                        abort_failover = True
                        break
                except Exception as exc:
                    last_error = str(exc)
                    logger.warning(
                        "Passive relay %s unreachable for [%s]: %s",
                        peer_id,
                        chk_id,
                        exc,
                    )

        if not tried_pids:
            raise RuntimeError("No passive relay peers available in DHT or seed list")
        raise RuntimeError(
            f"Failed storing checkpoint [{chk_id}] via passive relays ({len(tried_pids)} tried): {last_error}"
        )

    def receive_backup(
        self,
        checkpoint_id: str,
        serializer_name: Optional[str] = None,
        timeout: Optional[float] = None,
    ) -> Tuple[Any, Dict[str, Any]]:
        """Recover checkpoint activation directly from any k surviving passive peers."""
        overall_timeout = self.restore_timeout if timeout is None else float(timeout)
        per_call_timeout = min(self.chunk_timeout, overall_timeout)
        dht_timeout = self.dht_timeout if timeout is None else min(self.dht_timeout, overall_timeout)
        dht_key = f"/{NS_STORAGE_INDEX}/{checkpoint_id}"
        try:
            raw_manifest = self.p2p.dht_get_value(dht_key, timeout=dht_timeout)
        except TimeoutError as exc:
            logger.warning("Initial DHT lookup timed out for [%s]: %s", checkpoint_id, exc)
            raw_manifest = None
        if not raw_manifest and self.seed_endpoints:
            reconnected = False
            for ep in self.seed_endpoints:
                pid = _extract_peer_id(ep)
                if not pid or not ep.startswith("/"):
                    continue
                if self.p2p.has_live_connection(pid):
                    continue
                try:
                    self.p2p.connect_peer(ep, add_to_dht=True, timeout=self.connect_timeout)
                    reconnected = True
                except Exception:
                    continue
            if reconnected:
                try:
                    raw_manifest = self.p2p.dht_get_value(dht_key, timeout=dht_timeout)
                except TimeoutError as exc:
                    logger.warning("Retry DHT lookup timed out for [%s]: %s", checkpoint_id, exc)
                    raw_manifest = None
        if not raw_manifest:
            raise FileNotFoundError(
                f"Checkpoint manifest not found in DHT storage_index for id: {checkpoint_id}"
            )

        manifest = json.loads(raw_manifest.decode("utf-8"))
        k = int(manifest["k"])
        m = int(manifest["m"])
        original_length = int(manifest["original_length"])
        serializer_to_use = serializer_name or manifest.get("serializer", "raw")
        chunks_info: List[Dict[str, Any]] = manifest["chunks"]

        seed_addrs_by_pid: Dict[str, List[str]] = {}
        for ep in self.seed_endpoints:
            pid = _extract_peer_id(ep)
            if pid and ep.startswith("/"):
                seed_addrs_by_pid.setdefault(pid, []).append(ep)

        targets: List[Tuple[str, Sequence[str], bytes]] = []
        chunk_meta_by_target: List[Dict[str, Any]] = []
        for meta in chunks_info:
            peer_id = meta.get("peer_id") or _extract_peer_id(meta.get("endpoint", ""))
            if not peer_id:
                continue
            addrs: List[str] = []
            for a in (meta.get("addrs") or []):
                if not a:
                    continue
                try:
                    norm_a = normalize_multiaddr(str(a), require_peer_id=False)
                except ValueError as exc:
                    logger.warning(
                        "Skipping malformed chunk addr %r for peer %s: %s",
                        a,
                        peer_id,
                        exc,
                    )
                    continue
                if is_wildcard_multiaddr(norm_a):
                    continue
                if norm_a not in addrs:
                    addrs.append(norm_a)
            ep = meta.get("endpoint")
            if ep and str(ep).strip().startswith("/"):
                try:
                    norm_ep = normalize_multiaddr(str(ep), require_peer_id=False)
                except ValueError as exc:
                    logger.warning(
                        "Skipping malformed chunk endpoint %r for peer %s: %s",
                        ep,
                        peer_id,
                        exc,
                    )
                else:
                    if not is_wildcard_multiaddr(norm_ep) and norm_ep not in addrs:
                        addrs.append(norm_ep)
            addrs = list(dict.fromkeys(addrs + seed_addrs_by_pid.get(peer_id, [])))
            req_bytes = storage_pb2.GetChunkRequest(chunk_id=meta["chunk_id"]).SerializeToString()
            targets.append((peer_id, addrs, req_bytes))
            chunk_meta_by_target.append(meta)

        seen_indices: set[int] = set()

        def _validate_chunk(target_idx: int, resp_bytes: bytes) -> Optional[Tuple[int, bytes]]:
            meta = chunk_meta_by_target[target_idx]
            chunk_idx = int(meta["chunk_index"])
            if chunk_idx in seen_indices:
                return None

            resp = storage_pb2.GetChunkResponse.FromString(resp_bytes)
            if not resp.found:
                return None

            data = resp.data
            actual_hash = hashlib.sha256(data).hexdigest()
            if actual_hash != meta["checksum_sha256"]:
                logger.warning(
                    "Corrupt chunk %s from %s",
                    meta["chunk_id"],
                    meta.get("peer_id") or meta.get("endpoint"),
                )
                return None

            seen_indices.add(chunk_idx)
            return chunk_idx, data

        shards = self.p2p.rpc_call_first_k(
            targets=targets,
            method="GetChunk",
            k=k,
            validate_fn=_validate_chunk,
            per_call_timeout=per_call_timeout,
            overall_timeout=overall_timeout,
        )

        if len(shards) < k:
            raise RuntimeError(
                f"Failed to restore checkpoint [{checkpoint_id}]: only retrieved "
                f"{len(shards)}/{k} chunks required for RS reconstruction."
            )

        block_indices = [idx for idx, _ in shards]
        available_blocks = [data for _, data in shards]

        codec = RSCodec(k=k, m=m)
        reconstructed_bytes = codec.decode(available_blocks, block_indices, original_length)

        serializer = get_serializer(serializer_to_use)
        payload, meta = serializer.deserialize(reconstructed_bytes)
        logger.info(
            "Successfully restored checkpoint [%s] from %d surviving chunks.",
            checkpoint_id,
            len(shards),
        )
        return payload, meta
