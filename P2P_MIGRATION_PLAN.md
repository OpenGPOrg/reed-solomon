# `py-libp2p` NAT Traversal & TLS 1.3 Migration Plan (`rs_p2p`)

Companion plan to [`../opengp-active-node/docs/P2P_MIGRATION_PLAN.md`](../opengp-active-node/docs/P2P_MIGRATION_PLAN.md), covering the **`reed-solomon`** (`rs_p2p`) passive storage overlay migration to **`py-libp2p`** (`libp2p>=0.8.0`).

---

## 1. Goals & Architectural Alignment

Moving `rs_p2p` onto `py-libp2p` brings NAT traversal and mutual TLS 1.3 to volunteer passive storage peers while preserving the existing ADRs in [DECISIONS.md](DECISIONS.md):

- **ADR-1 & ADR-2 Preserved:** `StorageService.StoreCheckpoint` continues offloading RS `(k, m)` encoding and chunk dispersal onto the receiving passive coordinator (storing chunk `#0` locally in `DiskStorage` and fanning out `k + m - 1` chunks in parallel), while `ActiveNodeClient.receive_backup()` pulls `k` surviving chunks directly in parallel.
- **ADR-3 & ADR-4 Preserved:** Synchronous `StoreCheckpoint` confirmation and client-side `ActivationSerializer` (`TensorActivationSerializer`, `RawBytesSerializer`, `JSONPayloadSerializer`) remain unchanged.
- **ADR-5 Preserved (Zero Routing-Table Pollution):** `PassivePeerServer` runs `KadDHT` in **Server Mode** (`DHTMode.SERVER`), whereas `ActiveNodeClient` runs `KadDHT` in **Client Mode** (`DHTMode.CLIENT`). Ephemeral active workers still never pollute passive Kademlia buckets.
- **Resolves Open Issues in [TODO.md](TODO.md):**
  - **TODO #5 (Multi-Seed Split-Brain):** Native `KadDHT` bootstrap + periodic random-walk / peer routing + multiaddr seeds allow joining multiple seeds cleanly without creating isolated Kademlia islands.
  - **TODO #6 (`200ms` Wi-Fi Connect Cap):** Replacing custom gRPC channel pooling with `py-libp2p` eliminates the aggressive `grpc.min_reconnect_backoff_ms=200` timeout on WAN/Wi-Fi.
  - **Transport Security:** `libp2p-tls` (`/tls/1.0.0`) provides mutual TLS 1.3 encryption + Ed25519 `PeerID` verification (with Noise fallback) even across Circuit Relay v2 hops.

---

## 2. File Impact Map (`reed-solomon`)

| Module / Path | Action | Notes |
| :--- | :--- | :--- |
| `src/rs_p2p/core/codec.py` | **Unchanged** | `RSCodec` (`zfec`) stays untouched |
| `src/rs_p2p/core/serializer.py` | **Unchanged** | `ActivationSerializer` registry stays untouched |
| `src/rs_p2p/storage/disk.py` | **Unchanged** | Atomic `DiskStorage` (`NamedTemporaryFile` + `os.replace`) stays untouched |
| `proto/storage.proto` | **Minor Update** | Keep existing request/response message schemas; wrap transport via `RpcFrame` (4-byte length-prefixed Protobuf over `/opengp/storage/1.0.0`) |
| `src/rs_p2p/dht/kademlia.py`, `src/rs_p2p/dht/node.py`, `proto/dht.proto` | **Replaced (Phase 2)** | Replaced by `py-libp2p` `KadDHT` (`DHTMode.SERVER` / `DHTMode.CLIENT`) inside `src/rs_p2p/p2p/` |
| **NEW** `src/rs_p2p/p2p/` | **Created (Phase 1)** | Background Trio thread runner, persistent Ed25519 key (`peer.key`), `TLSTransport` (`/tls/1.0.0`), `RpcFrame` stream RPC (`64 MiB` max), high-limit Circuit Relay v2 daemon, AutoNAT, DCUtR, `KadDHT` wrapper |
| `src/rs_p2p/network/services.py` | **Refactored (Phase 2)** | Remove `DHTServicer`; keep `StorageServicer` RAID/failover/rollback logic; identify peers by `peer_id` + multiaddr hints instead of `host:port` |
| `src/rs_p2p/network/peer_node.py` | **Refactored (Phase 2)** | Host `py-libp2p` server node + `/opengp/storage/1.0.0` handler + `KadDHT` Server Mode |
| `src/rs_p2p/network/client.py` | **Refactored (Phase 2)** | Keep `ActiveNodeClient` public Python API (`send_checkpoint_activations`, `receive_backup`, `close`) 100% compatible with `opengp-active-node` [passive_store.py](../opengp-active-node/src/opengp_mesh/common/passive_store.py) |
| `main.py`, `src/rs_p2p/config.py`, `tests/` | **Updated (Phase 1–2)** | Add `main.py relay` subcommand; accept multiaddrs in `--seeds`; update tests for NAT/Relay/TLS and `m=2` fault tolerance |

---

## 3. Phases Relevant to `reed-solomon`

### Phase 0 — Plan, Dependencies, Stubs & Empirical `py-libp2p` Probe
- Document finalized migration plan in both repos.
- Add `libp2p>=0.8.0` and align `grpcio`, `grpcio-tools`, and `protobuf>=5.26.1,<7.0.0` in `pyproject.toml`; run `uv sync`.
- Regenerate `src/rs_p2p/proto/*` stubs and verify all 3 baseline test suites (`test_codec_and_serializer.py`, `test_dht_and_bugfixes.py`, `test_p2p_pipeline.py`) pass.
- Empirically verify `py-libp2p` v0.8.x APIs (`new_host`, `TLSTransport`, Circuit Relay v2 limits, `DCUtR`, AutoNAT, `KadDHT` Server/Client mode, Ed25519 key persistence, and background `trio` thread bridge) via a 2-host TLS 1.3 smoke test.

### Phase 1 — Core `src/rs_p2p/p2p/` Transport Layer
- Implement thread-safe `TrioLoopThread` bridge (`trio.from_thread.run` for callers, `trio.to_thread.run_sync` for blocking handlers).
- Load/persist Ed25519 identity keypair at `<storage_dir>/peer.key` (ephemeral in memory for Client Mode).
- Build `P2PNode` using `TLSTransport` (`/tls/1.0.0`), AutoNAT, DCUtR, Circuit Relay v2 client reservation, and custom-limit Relay v2 server (`main.py relay`, raising limits well above the default 128 KiB / 2 min for multi-MB checkpoints).
- Implement 4-byte length-prefixed `RpcFrame` unary stream client/server on `/opengp/storage/1.0.0` with a `64 MiB` max message size.
- Wrap `KadDHT` (`DHTMode.SERVER` / `DHTMode.CLIENT`, custom namespace validator for `/storage_index/` manifests, and local persistence/republish as needed).

### Phase 2 — Migrate `StorageServicer`, `PassivePeerServer` & `ActiveNodeClient`
- Update `StorageServicer` to store `peer_id` + multiaddr hints in chunk/manifest records and dial remote peers by `peer_id` over `/opengp/storage/1.0.0` (with peer store address seeding from DHT + manifest hints).
- Keep `ActiveNodeClient(seed_endpoints=..., client_node_id=...)`, `send_checkpoint_activations(...)`, `receive_backup(...)`, and `close()` signatures compatible so `opengp-active-node` `CheckpointManager` works seamlessly once Phase 2 lands (accepting multiaddrs or `host:port` where applicable).
- Remove custom `dht.proto` / `kademlia.py` / `node.py` once all unit and integration tests pass on `py-libp2p`.

### Phase 5 — Cross-Repo Verification & Documentation Sync
- Verify end-to-end M4 active+passive chaos failover over `py-libp2p` (including Circuit Relay v2 fallback and tampered-PeerID rejection).
- Update `README.md`, `DECISIONS.md`, and `TODO.md`.

---

## 4. Phase Status Tracker

| Phase | Status | Notes |
| :--- | :--- | :--- |
| **Phase 0** — Plan, Dependencies, Stubs & API Probe | `DONE` | Plan docs created, `libp2p==0.8.3` + `protobuf==6.33.6` installed, stubs regenerated, 3/3 test suites & TLS 1.3 Trio-thread probe passed |
| **Phase 1** — `src/rs_p2p/p2p/` Core `py-libp2p` Transport | `DONE` | Built `identity.py`, `framing.py`, `trio_runner.py`, `dht_validator.py`, `node.py`, `main.py relay`; `test_p2p_transport.py` (4/4), all 3 existing `rs_p2p` suites, and `opengp-active-node` 22/22 `pytest` pass |
| **Phase 2** — `StorageServicer`, `PassivePeerServer` & `ActiveNodeClient` Migration | `DONE` | Migrated `StorageServicer`, `PassivePeerServer`, `ActiveNodeClient`, and `main.py` CLI (`--relay`/`--psk`) to `py-libp2p` TLS 1.3 + `KadDHT`; removed legacy gRPC/DHT stubs & files; added `known_storage_peer_addrs` lookup fast-path; all 4 `rs_p2p` suites and 22/22 `opengp-active-node` `pytest` pass |
| **Phase 5** — Cross-Repo M4 Chaos Verification & Docs Sync | `DONE` | Removed unused legacy gRPC/Kademlia constants (`config.py`), added `test_tls_rejects_tampered_peer_id` (`5/5` in `test_p2p_transport.py`), hardened relayed storage peer selection (`has_live_storage_connection`, non-disconnect on `"protocol not supported"`), added `_SafeCircuitV2Protocol`, `_purge_closed_connections_async()`, non-cancelling `rpc_call_first_k()`, and `receive_backup()` seed merging + DHT reconnect; synced `README.md`, `DECISIONS.md`, and `TODO.md`; verified all `4/4` `rs_p2p` suites (`6/6` `test_dht_and_bugfixes.py`), CLI `--help`, and `34/34` `opengp-active-node` `pytest` |

---

## 5. Phase 0 Verified Environment & `py-libp2p` API Notes

- **Verified Dependency Versions:** `libp2p==0.8.3`, `trio==0.35.0`, `protobuf==6.33.6`, `grpcio==1.84.0`, `grpcio-tools==1.81.2`, `aioquic==1.9.2`, `multiaddr==0.3.1`, `zfec==1.6.0.0`.
- **Baseline Tests:** `test_codec_and_serializer.py`, `test_dht_and_bugfixes.py`, and `test_p2p_pipeline.py` all passed after regenerating protobuf/gRPC stubs.
- **Verified `py-libp2p==0.8.3` Findings:**
  1. **`TLSTransport` (`/tls/1.0.0`) + Trio Bridge:** `async with host.run(listen_addrs=...)` inside a daemon `trio.run` thread with `trio.from_thread.run(...)` passed a 2-host TLS 1.3 1 MiB round-trip in 312.4 ms with clean shutdown (`libp2p.tools.async_service` does not exist in `0.8.3`).
  2. **Ed25519 Key Persistence:** `create_new_key_pair()` keys round-trip via 32-byte `private_key.to_bytes()` and `Ed25519PrivateKey.from_bytes(...)`.
  3. **`KadDHT` Subnet Cap:** Default `MAX_PEERS_PER_SUBNET = 2` caps k-buckets at 2 peers per `/24` IPv4 subnet; pass `max_peers_per_subnet=0` in Phase 1–2 for localhost 6-node tests and multi-node LAN clusters.
  4. **`CircuitV2Protocol` Reservation Cap:** `DEFAULT_RELAY_LIMITS` sets `duration=3600`, `data=1073741824` (1 GiB), `max_circuit_conns=8`, and `max_reservations=4` — raise `max_reservations` and `max_circuit_conns` on our relay node (`main.py relay`) to support 6+ passive peers plus active clients.
  5. **`CircuitV2Protocol._active_relays` Peer-ID Collision:** Upstream `0.8.3` keys `_active_relays` by single `peer_id`, so ending an old circuit closes newer circuits sharing a source or destination peer and raises `KeyError`. `node.py` uses `_SafeCircuitV2Protocol` + `_CircuitRegistryShim` to scope teardown per `(src_stream, dst_stream)` pair.
  6. **`BasicHost.connect()` Closed-Connection Short-Circuit:** `BasicHost.connect()` returns early when `swarm.connections[pid]` holds only `is_closed=True` connections; `P2PNode` calls `_purge_closed_connections_async()` before `host.connect()` / `circuit_transport.dial()`.
  7. **Cancellation-Safe `rpc_call_first_k()` over Shared Relays:** Cancelling a Trio nursery mid-dial while dialing dead peers through `CircuitV2Transport` -> `TLSTransport.write()` poisons the shared `Client <-> Relay` TLS/Yamux socket; `rpc_call_first_k()` prioritizes live-connected targets first (`len(connected_batch) >= k`) and waits on a `trio.Event` inside `self._nursery` instead of cancelling in-flight dials.
