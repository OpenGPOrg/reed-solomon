"""py-libp2p Chunk Storage and Passive-Layer RAID Coordination Services."""

from __future__ import annotations

from collections import deque
from concurrent.futures import ThreadPoolExecutor, as_completed
import hashlib
import json
import logging
import threading
import time
from typing import Any, Dict, List, Optional, Tuple
import uuid

from ..config import (
    DEFAULT_DELETE_CHUNK_TIMEOUT_SEC,
    DEFAULT_DHT_TIMEOUT_SEC,
    DEFAULT_K,
    DEFAULT_M,
    DEFAULT_STORE_CHUNK_TIMEOUT_SEC,
    NS_STORAGE_INDEX,
    P2P_STORAGE_PROTOCOL,
)
from ..core.codec import RSCodec
from ..p2p import P2PNode, make_dht_target_key
from ..proto import storage_pb2
from ..storage.disk import DiskStorage

logger = logging.getLogger("StorageServices")


def _sha256_int(value: str) -> int:
    return int.from_bytes(hashlib.sha256(value.encode("utf-8")).digest(), "big")


class StorageServicer:
    """Service exposing chunk operations and passive-layer RAID coordination over py-libp2p."""

    def __init__(
        self,
        storage: DiskStorage,
        p2p_node: Optional[P2PNode] = None,
        chunk_timeout: float = DEFAULT_STORE_CHUNK_TIMEOUT_SEC,
        dht_timeout: float = DEFAULT_DHT_TIMEOUT_SEC,
        delete_timeout: float = DEFAULT_DELETE_CHUNK_TIMEOUT_SEC,
    ) -> None:
        self.storage = storage
        self.p2p_node = p2p_node
        self.chunk_timeout = float(chunk_timeout)
        self.dht_timeout = float(dht_timeout)
        self.delete_timeout = float(delete_timeout)

    def register_handlers(self, p2p_node: P2PNode) -> None:
        """Bind all StorageService protobuf handlers onto p2p_node."""
        self.p2p_node = p2p_node
        p2p_node.register_rpc_handler("StoreChunk", self._rpc_store_chunk)
        p2p_node.register_rpc_handler("GetChunk", self._rpc_get_chunk)
        p2p_node.register_rpc_handler("HasChunk", self._rpc_has_chunk)
        p2p_node.register_rpc_handler("DeleteChunk", self._rpc_delete_chunk)
        p2p_node.register_rpc_handler("GetHealth", self._rpc_get_health)
        p2p_node.register_rpc_handler("StoreCheckpoint", self._rpc_store_checkpoint)

    def close(self) -> None:
        pass

    # --- Protobuf RPC Wrappers ---

    def _rpc_store_chunk(self, raw: bytes) -> bytes:
        req = storage_pb2.StoreChunkRequest.FromString(raw)
        return self.StoreChunk(req).SerializeToString()

    def _rpc_get_chunk(self, raw: bytes) -> bytes:
        req = storage_pb2.GetChunkRequest.FromString(raw)
        return self.GetChunk(req).SerializeToString()

    def _rpc_has_chunk(self, raw: bytes) -> bytes:
        req = storage_pb2.HasChunkRequest.FromString(raw)
        return self.HasChunk(req).SerializeToString()

    def _rpc_delete_chunk(self, raw: bytes) -> bytes:
        req = storage_pb2.DeleteChunkRequest.FromString(raw)
        return self.DeleteChunk(req).SerializeToString()

    def _rpc_get_health(self, raw: bytes) -> bytes:
        req = storage_pb2.HealthRequest.FromString(raw)
        return self.GetHealth(req).SerializeToString()

    def _rpc_store_checkpoint(self, raw: bytes) -> bytes:
        req = storage_pb2.StoreCheckpointRequest.FromString(raw)
        return self.StoreCheckpoint(req).SerializeToString()

    # --- Domain Handlers ---

    def StoreChunk(
        self, request: storage_pb2.StoreChunkRequest, context: Any = None
    ) -> storage_pb2.StoreChunkResponse:
        chunk_id = request.chunk_id
        data = request.data
        checksum = request.checksum_sha256

        if checksum:
            computed = hashlib.sha256(data).hexdigest()
            if computed != checksum:
                logger.warning(
                    "Checksum mismatch for chunk %s: %s != %s",
                    chunk_id,
                    computed,
                    checksum,
                )
                return storage_pb2.StoreChunkResponse(
                    success=False,
                    error_message="Checksum verification failed",
                    bytes_written=0,
                )

        try:
            written = self.storage.write_chunk(chunk_id, data)
            return storage_pb2.StoreChunkResponse(
                success=True,
                bytes_written=written,
            )
        except Exception as exc:
            logger.error("Failed to write chunk %s: %s", chunk_id, exc)
            return storage_pb2.StoreChunkResponse(
                success=False,
                error_message=str(exc),
                bytes_written=0,
            )

    def GetChunk(
        self, request: storage_pb2.GetChunkRequest, context: Any = None
    ) -> storage_pb2.GetChunkResponse:
        chunk_id = request.chunk_id
        data = self.storage.read_chunk(chunk_id)
        if data is None:
            return storage_pb2.GetChunkResponse(found=False)

        checksum = hashlib.sha256(data).hexdigest()
        return storage_pb2.GetChunkResponse(
            found=True,
            data=data,
            checksum_sha256=checksum,
        )

    def HasChunk(
        self, request: storage_pb2.HasChunkRequest, context: Any = None
    ) -> storage_pb2.HasChunkResponse:
        exists, size_b = self.storage.has_chunk(request.chunk_id)
        return storage_pb2.HasChunkResponse(exists=exists, size_bytes=size_b)

    def DeleteChunk(
        self, request: storage_pb2.DeleteChunkRequest, context: Any = None
    ) -> storage_pb2.DeleteChunkResponse:
        success = self.storage.delete_chunk(request.chunk_id)
        return storage_pb2.DeleteChunkResponse(success=success)

    def GetHealth(
        self, request: storage_pb2.HealthRequest, context: Any = None
    ) -> storage_pb2.HealthResponse:
        stats = self.storage.get_stats()
        return storage_pb2.HealthResponse(
            node_id=stats["node_id"],
            status="healthy",
            chunk_count=stats["chunk_count"],
            free_bytes=stats["free_bytes"],
        )

    def _select_remote_candidates(
        self,
        checkpoint_id: str,
        total_chunks: int,
        force_dht_discovery: bool = False,
    ) -> List[Tuple[str, List[str]]]:
        """Select distinct passive storage peers ordered by XOR distance to checkpoint_id."""
        assert self.p2p_node is not None
        self_pid = self.p2p_node.peer_id
        dedup_pids: Dict[str, List[str]] = {}
        for pid, addrs, is_live_storage in self.p2p_node.known_storage_peers_detail(
            protocol=P2P_STORAGE_PROTOCOL
        ):
            if not pid or pid == self_pid or pid in dedup_pids:
                continue
            if addrs or is_live_storage:
                dedup_pids[pid] = list(addrs)

        needed_remote = max(1, total_chunks - 1)
        if force_dht_discovery or len(dedup_pids) < needed_remote:
            target_key = make_dht_target_key(checkpoint_id)
            discovered = self.p2p_node.dht_find_closest_peers(
                target_key, count=max(20, total_chunks * 2)
            )
            known = self.p2p_node.known_storage_peers(protocol=P2P_STORAGE_PROTOCOL)
            for pid in discovered + known:
                if not pid or pid == self_pid or pid in dedup_pids:
                    continue
                if not self.p2p_node.is_storage_peer(pid, protocol=P2P_STORAGE_PROTOCOL):
                    continue
                addrs = self.p2p_node.get_peer_addrs(pid)
                if not addrs:
                    addrs = self.p2p_node.dht_find_peer(pid)
                if not addrs and not self.p2p_node.has_live_storage_connection(
                    pid, protocol=P2P_STORAGE_PROTOCOL
                ):
                    continue
                dedup_pids[pid] = addrs

        target_int = _sha256_int(checkpoint_id)
        ordered = list(dedup_pids.items())
        ordered.sort(key=lambda item: _sha256_int(item[0]) ^ target_int)
        return ordered

    def _rollback_chunks(
        self,
        local_chunk_id: str,
        remote_uploads: List[Tuple[str, str, List[str]]],
    ) -> None:
        try:
            self.storage.delete_chunk(local_chunk_id)
        except Exception:
            pass
        if self.p2p_node is None:
            return
        for chunk_id, peer_id, addrs in remote_uploads:
            try:
                req = storage_pb2.DeleteChunkRequest(chunk_id=chunk_id).SerializeToString()
                self.p2p_node.rpc_call(
                    peer_id, "DeleteChunk", req, target_addrs=addrs, timeout=self.delete_timeout
                )
            except Exception:
                pass

    def StoreCheckpoint(
        self, request: storage_pb2.StoreCheckpointRequest, context: Any = None
    ) -> storage_pb2.StoreCheckpointResponse:
        """Perform passive-layer RS encoding, chunk dispersal with failover, and DHT manifest put."""
        if self.p2p_node is None or not self.p2p_node.is_running:
            return storage_pb2.StoreCheckpointResponse(
                success=False,
                error_message="P2PNode not attached or not running on StorageServicer",
            )

        k = request.k or DEFAULT_K
        m = request.m or DEFAULT_M
        try:
            codec = RSCodec(k=k, m=m)
        except ValueError as exc:
            return storage_pb2.StoreCheckpointResponse(
                success=False, error_message=str(exc)
            )

        try:
            metadata: Dict[str, Any] = (
                json.loads(request.metadata_json) if request.metadata_json else {}
            )
        except Exception as exc:
            return storage_pb2.StoreCheckpointResponse(
                success=False, error_message=f"Invalid metadata_json: {exc}"
            )

        chk_id = request.checkpoint_id or f"chk_{uuid.uuid4().hex[:12]}"
        serializer_name = request.serializer_name or "raw"

        chunks, original_length = codec.encode(request.serialized_payload)
        total_chunks = k + m
        needed_remote = total_chunks - 1

        remote_candidates = self._select_remote_candidates(chk_id, total_chunks)
        if len(remote_candidates) < needed_remote:
            return storage_pb2.StoreCheckpointResponse(
                success=False,
                checkpoint_id=chk_id,
                error_message=(
                    f"Insufficient passive peers available: need {total_chunks} "
                    f"(1 local + {needed_remote} remote), found {1 + len(remote_candidates)}"
                ),
            )

        # ADR-2: Store chunk #0 locally on this receiving passive node
        chunk0 = chunks[0]
        chunk0_id = f"{chk_id}_chunk_0"
        chunk0_checksum = hashlib.sha256(chunk0).hexdigest()
        try:
            self.storage.write_chunk(chunk0_id, chunk0)
        except Exception as exc:
            return storage_pb2.StoreCheckpointResponse(
                success=False,
                checkpoint_id=chk_id,
                error_message=f"Failed writing local chunk {chunk0_id}: {exc}",
            )

        local_record = {
            "chunk_id": chunk0_id,
            "chunk_index": 0,
            "chunk_type": "data",
            "checksum_sha256": chunk0_checksum,
            "size_bytes": len(chunk0),
            "peer_id": self.p2p_node.peer_id,
            "addrs": self.p2p_node.all_addrs,
            "endpoint": self.p2p_node.primary_addr,
        }

        primary_targets = remote_candidates[:needed_remote]
        backup_queue = deque(remote_candidates[needed_remote:])
        seen_candidate_pids = {pid for pid, _ in remote_candidates}
        dht_refreshed = [False]
        queue_lock = threading.Lock()
        discovery_lock = threading.Lock()

        def _next_backup_candidate() -> Optional[Tuple[str, List[str]]]:
            with queue_lock:
                if backup_queue:
                    return backup_queue.popleft()
            with discovery_lock:
                with queue_lock:
                    if backup_queue:
                        return backup_queue.popleft()
                    if dht_refreshed[0]:
                        return None
                    dht_refreshed[0] = True

                assert self.p2p_node is not None
                refreshed = self._select_remote_candidates(
                    chk_id, total_chunks, force_dht_discovery=True
                )
                with queue_lock:
                    for cand in refreshed:
                        if cand[0] not in seen_candidate_pids:
                            seen_candidate_pids.add(cand[0])
                            backup_queue.append(cand)
                    return backup_queue.popleft() if backup_queue else None

        def _upload_remote_chunk(
            idx: int, chunk_bytes: bytes, initial_target: Tuple[str, List[str]]
        ) -> Tuple[bool, Optional[Dict[str, Any]], str]:
            chunk_type = "data" if idx < k else "parity"
            chunk_id = f"{chk_id}_chunk_{idx}"
            checksum = hashlib.sha256(chunk_bytes).hexdigest()
            candidate: Optional[Tuple[str, List[str]]] = initial_target
            last_error = "no candidate available"

            eff_chunk_timeout = max(
                self.chunk_timeout,
                min(300.0, 30.0 + len(chunk_bytes) / (128 * 1024)),
            )
            while candidate is not None:
                cand_pid, cand_addrs = candidate
                req = storage_pb2.StoreChunkRequest(
                    chunk_id=chunk_id,
                    chunk_index=idx,
                    data=chunk_bytes,
                    checksum_sha256=checksum,
                )
                try:
                    raw_resp = self.p2p_node.rpc_call(
                        cand_pid,
                        "StoreChunk",
                        req.SerializeToString(),
                        target_addrs=cand_addrs,
                        timeout=eff_chunk_timeout,
                    )
                    resp = storage_pb2.StoreChunkResponse.FromString(raw_resp)
                    if resp.success:
                        return (
                            True,
                            {
                                "chunk_id": chunk_id,
                                "chunk_index": idx,
                                "chunk_type": chunk_type,
                                "checksum_sha256": checksum,
                                "size_bytes": len(chunk_bytes),
                                "peer_id": cand_pid,
                                "addrs": cand_addrs,
                                "endpoint": cand_addrs[0] if cand_addrs else cand_pid,
                            },
                            "",
                        )
                    last_error = resp.error_message or "StoreChunk returned success=False"
                    logger.warning(
                        "Peer %s rejected chunk %s: %s",
                        cand_pid,
                        chunk_id,
                        last_error,
                    )
                except Exception as exc:
                    last_error = str(exc)
                    logger.warning(
                        "Failed uploading chunk %s to %s: %s",
                        chunk_id,
                        cand_pid,
                        exc,
                    )

                candidate = _next_backup_candidate()

            return False, None, last_error

        uploaded_manifest_chunks: List[Dict[str, Any]] = [local_record]
        remote_uploads: List[Tuple[str, str, List[str]]] = []
        errors: List[str] = []

        if needed_remote > 0:
            with ThreadPoolExecutor(max_workers=needed_remote) as executor:
                futures = [
                    executor.submit(_upload_remote_chunk, idx, chunks[idx], target)
                    for idx, target in zip(range(1, total_chunks), primary_targets)
                ]
                for fut in as_completed(futures):
                    ok, record, err = fut.result()
                    if ok and record is not None:
                        uploaded_manifest_chunks.append(record)
                        remote_uploads.append(
                            (record["chunk_id"], record["peer_id"], record["addrs"])
                        )
                    else:
                        errors.append(err)

        if errors:
            self._rollback_chunks(chunk0_id, remote_uploads)
            return storage_pb2.StoreCheckpointResponse(
                success=False,
                checkpoint_id=chk_id,
                error_message=f"Chunk dispersal failed: {errors[0]}",
            )

        uploaded_manifest_chunks.sort(key=lambda c: c["chunk_index"])

        now = time.time()
        manifest = {
            "checkpoint_id": chk_id,
            "k": k,
            "m": m,
            "original_length": original_length,
            "serializer": serializer_name,
            "metadata": metadata,
            "coordinator_peer_id": self.p2p_node.peer_id,
            "coordinator_endpoint": self.p2p_node.primary_addr,
            "created_at": now,
            "updated_at": now,
            "chunks": uploaded_manifest_chunks,
        }

        dht_key = f"/{NS_STORAGE_INDEX}/{chk_id}"
        try:
            self.p2p_node.dht_put_value(
                dht_key,
                json.dumps(manifest).encode("utf-8"),
                timeout=self.dht_timeout,
            )
        except Exception as exc:
            self._rollback_chunks(chunk0_id, remote_uploads)
            return storage_pb2.StoreCheckpointResponse(
                success=False,
                checkpoint_id=chk_id,
                error_message=f"Failed to publish checkpoint manifest to DHT: {exc}",
            )

        logger.info(
            "[%s] Stored checkpoint [%s] (%d bytes) across %d passive peers (chunk #0 local).",
            self.p2p_node.peer_id,
            chk_id,
            original_length,
            total_chunks,
        )
        return storage_pb2.StoreCheckpointResponse(
            success=True,
            checkpoint_id=chk_id,
            manifest_json=json.dumps(manifest),
        )
