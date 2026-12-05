# Issues Tracker & Future Enhancements

## Resolved Issues

### 1. [Resolved] Prevent Client-Only `ActiveNodeClient` (`port=0`) from Polluting DHT `RoutingTable`
- **Resolution:** Enforced Kademlia Server Mode vs. Client Mode (`_install_client_isolation_guard()` in `src/rs_p2p/p2p/node.py` + `DHTMode.SERVER` / `DHTMode.CLIENT` with `listen_port=-1`). Only passive peers advertising `P2P_STORAGE_PROTOCOL` enter passive routing tables.
- **Verified by:** `tests/test_p2p_transport.py::test_kad_dht_six_localhost_servers_and_client_mode_isolation` and `tests/test_dht_and_bugfixes.py::test_active_client_does_not_pollute_routing_table`.

### 2. [Resolved] Passive Node Selection, Load-Balancing & Failover
- **Resolution:** Moved RS encoding and chunk dispersal onto the passive layer (`StorageServicer.StoreCheckpoint`). `ActiveNodeClient.send_checkpoint_activations()` selects a random passive relay via `_select_relay_candidates()` with caller-side relay failover. The receiving passive coordinator stores chunk `#0` locally, orders remote peers by SHA-256 XOR distance to `checkpoint_id`, and uses a `backup_queue` for chunk upload failover (rolling back partial chunks if fewer than `k + m` succeed).
- **Verified by:** `tests/test_dht_and_bugfixes.py::test_passive_raid_offload_local_chunk_and_failover` and `tests/test_p2p_pipeline.py`.

### 3. [Resolved] Use Actual Peer Identities & Deduplicate Physical Endpoints Across Buckets
- **Resolution:** Every passive node derives its canonical `PeerID` from its persistent Ed25519 keypair (`<storage_dir>/peer.key`), and `StorageServicer` / `ActiveNodeClient` deduplicate candidates strictly by `peer_id` so one physical node never receives multiple shards of the same checkpoint.
- **Verified by:** `tests/test_p2p_transport.py::test_ed25519_identity_persistence` and `tests/test_dht_and_bugfixes.py`.

### 4. [Resolved] Seed & Peer Restart Resilience (Disk-Backed State + Maintenance Loop)
- **Resolution:** `PassivePeerServer` persists `peer.key`, `known_peers.json`, and Trio `KadDHT` state in `storage_dir`. On startup, `PassivePeerServer` reloads persisted state, reconnects to known peers even when `--seeds` is empty, and runs periodic background `dht_refresh_and_republish()` maintenance.
- **Verified by:** `tests/test_dht_and_bugfixes.py::test_seed_restart_persistence_and_republish`.

### 5. [Resolved] Multi-Seed Split-Brain & Startup Order Race (`main.py seed` / `PassivePeerServer`)
- **Resolution:** Migrated `rs_p2p` onto native `py-libp2p` `KadDHT`, added `--seeds` support to `main.py seed` so multiple genesis seeds can interconnect, and persisted discovered multiaddrs in `<storage_dir>/known_peers.json` across restarts. `known_storage_peer_addrs()` + fallback DHT discovery cleanly locate connected storage peers without split-brain islands.
- **Verified by:** `tests/test_dht_and_bugfixes.py::test_seed_restart_persistence_and_republish` and `tests/test_p2p_pipeline.py`.

### 6. [Resolved] Aggressive `grpc.min_reconnect_backoff_ms = 200` on Wi-Fi LAN
- **Resolution:** Removed gRPC transport and legacy custom DHT code (`proto/dht.proto`, `src/rs_p2p/dht/`, `storage_pb2_grpc.py`) in favor of `/opengp/storage/1.0.0` `RpcFrame` streams over `py-libp2p` (`TLS 1.3`, Circuit Relay v2, DCUtR, AutoNAT) and removed unused gRPC constants from `src/rs_p2p/config.py`.
- **Verified by:** `tests/test_p2p_transport.py`, `tests/test_dht_and_bugfixes.py::test_relayed_passive_peer_store_and_restore`, and cross-repo `opengp-active-node/tests/test_p2p_m4_e2e.py`.

### 7. [Resolved] Mutual TLS 1.3 & Cross-NAT Passive Peer Connectivity
- **Resolution:** Added `libp2p-tls` (`/tls/1.0.0`) bound to persistent Ed25519 `peer.key` identities, optional swarm `--psk`, `P2PRelayServer` (`main.py relay` with `4 GiB` circuit limits), DCUtR, and AutoNAT.
- **Verified by:** `tests/test_p2p_transport.py` (including `test_tls_rejects_tampered_peer_id` and `test_circuit_relay_v2_relayed_tls_2mib_payload`) and `tests/test_dht_and_bugfixes.py::test_relayed_passive_peer_store_and_restore`.

---

## Bug Fixes Retained in the `py-libp2p` Architecture
- **Fast `k`-of-`n` Early Termination:** `P2PNode.rpc_call_first_k()` opens a Trio nursery for candidate `GetChunk` RPCs and cancels remaining tasks immediately once `k` SHA-256-verified shards arrive.
- **Concurrency & Atomic Disk Writes:** Protected handlers and state with `RLock`, made `DiskStorage.write_chunk` and JSON persistence atomic via `NamedTemporaryFile` + `os.replace`, and enforced strict `Manifest` validation in `StorageManifestValidator`.

---

## Future Enhancements
- **Optional Async `StoreCheckpoint` Mode:** Return immediately after staging raw activation payload on the passive relay while dispersing chunks asynchronously (for ultra-low-latency GPU pipelines that can trade synchronous durability confirmation).
- **Automated Chunk Auto-Healing:** Background scrubbing loop on passive peers to detect missing/corrupt peer chunks and reconstruct/re-replicate degraded checkpoints.
- **Optional At-Rest Shard Encryption:** Per-session client-side AEAD encryption of `activation_payload` before `StoreCheckpoint` so volunteer passive disks never hold plaintext activation bytes (complementing `libp2p-tls` in-transit encryption).
