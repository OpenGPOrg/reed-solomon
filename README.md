# Decentralized Reed-Solomon P2P Storage & `KadDHT` System (`py-libp2p`)

A fault-tolerant, peer-to-peer distributed storage system built in Python using **Reed-Solomon Erasure Coding** (`zfec`), **`py-libp2p`** (`libp2p>=0.8.0`), native **`KadDHT`** overlay routing, **mutual TLS 1.3** (`libp2p-tls` `/tls/1.0.0`), and NAT traversal (**Circuit Relay v2 + DCUtR + AutoNAT**).

Designed as a **decoupled passive storage layer** for distributed LLM pipeline activation checkpointing: active compute nodes offload serialization + RAID encoding/dispersal to a random passive peer, while recovering directly from `k` surviving peers in parallel.

---

## Architecture Highlights

```text
                                 ┌────────────────────────────────────────────────────────┐
                                 │        Passive KadDHT Overlay (/opengp/kad/1.0.0)       │
                                 │  DHTMode.SERVER: Passive peers (listen or relayed)     │
                                 │  Namespace: /storage_index/ (Validated JSON Manifests) │
                                 └───────────────┬────────────────────────┬───────────────┘
                                                 ▲                        ▲
                         Random Relay Discovery  │                        │ Manifest Store /
                         (DHTMode.CLIENT)        │                        │ Lookup
                                                 │                        │
[Active Compute Node A] ──────────[ActiveNodeClient SDK]                  │
                                  │ 1. Serialize locally                  │
                                  │ 2. Upload payload (StoreCheckpoint)   │
                                  ▼    over /opengp/storage/1.0.0 (TLS)   │
                        [Passive Relay Peer 0]────────────────────────────┘
                        │ • Stores Chunk #0 locally (DiskStorage)
                        │ • RS-encodes into k+m shards (zfec)
                        │ • Selects k+m-1 distinct peers (XOR-ordered + failover)
                        │ • Parallel P2P StoreChunk + puts manifest into KadDHT
                        ├──────────────────────┬──────────────────────┐
                        ▼                      ▼                      ▼
                [Passive Peer 1]       [Passive Peer 2]       [Passive Peer N]
                        │   (Direct TCP or Circuit Relay v2 + DCUtR)  │
                        └──────────────────────┼──────────────────────┘
                                               │ 1. ActiveNodeClient B fetches manifest
                                               │ 2. Parallel P2P GetChunk (fast-path k)
                                               ▼ 3. RS Decode & deserialize locally
                                      [Active Compute Node B]
```

### 1. Decoupled Active & Passive Layers (`DHTMode.CLIENT` vs. `DHTMode.SERVER`)
- **Passive Storage Overlay (`PassivePeerServer`)**: Runs native `py-libp2p` `KadDHT` in `DHTMode.SERVER` with a server-mode client-isolation guard so only storage-capable passive peers (`P2P_STORAGE_PROTOCOL`) enter K-buckets.
- **Active Compute Interface (`ActiveNodeClient`)**: Runs `KadDHT` in strict `DHTMode.CLIENT` with zero inbound listening ports (`listen_port=-1`), preventing compute node churn from polluting storage routing tables.
- **Fast-Path & XOR Load-Balanced Relay Offload**: `ActiveNodeClient.send_checkpoint_activations()` uses connected/cached storage peers (`known_storage_peer_addrs()`) with automatic random 256-bit `KadDHT` discovery fallback, uploading payloads to a random passive coordinator with failover.

### 2. Mutual TLS 1.3 & Cross-NAT Connectivity
- **`libp2p-tls` (`/tls/1.0.0`)**: Every passive peer persists a 32-byte Ed25519 identity keypair at `<storage_dir>/peer.key` (mode `0600`) and authenticates peers via X.509 certificate extensions bound cryptographically to their `PeerID` (no central CA required). Optionally supports private swarm pre-shared keys (`--psk`).
- **NAT Traversal**: Built-in **AutoNAT**, **Circuit Relay v2** (`RelayRole.HOP` via `main.py relay` or shared coordinator relay, configured with high resource limits: `4 GiB` / circuit, `1h` duration, `128` reservations, `256` circuits), and **DCUtR** hole punching. End-to-end `libp2p-tls` runs inside relayed circuits so relays only see ciphertext.
- **Eliminates Legacy gRPC Issues**: Replaces gRPC HTTP/2 transport completely — resolving the old `200ms` Wi-Fi `min_reconnect_backoff_ms` connect timeout and multi-seed split-brain (`main.py seed` now accepts `--seeds`, and peers persist `known_peers.json` + KadDHT state).

### 3. Framed Protobuf Wire Transport (`/opengp/storage/1.0.0`)
- Runs over multiplexed `py-libp2p` streams with a `[4-byte !I big-endian length][RpcFrame]` envelope (`64 MiB` max payload) carrying serialized `proto/storage.proto` messages (`StoreCheckpoint`, `StoreChunk`, `GetChunk`, `HasChunk`, `DeleteChunk`, `GetHealth`).
- Reads execute `rpc_call_first_k()` concurrently over Trio tasks and cancel slow tail RPCs as soon as `k` SHA-256-verified shards arrive.

### 4. Configurable Checkpoint Activation Format
Extensible `ActivationSerializer` abstract base class with pluggable serializers:
- `TensorActivationSerializer`: LLM activation serialization with tensor metadata (`shape`, `dtype`, `layer_index`, `sequence_id`).
- `RawBytesSerializer`: Header-prefixed raw bytes buffer.
- `JSONPayloadSerializer`: Generic JSON-serializable dictionaries.
- Custom serializers can be registered via `register_serializer("custom", MySerializer())`.

---

## Repository Structure

```text
reed-solomon/
├── proto/
│   └── storage.proto                  # StorageService messages & P2P RpcFrame envelope
│
├── src/rs_p2p/
│   ├── config.py                      # RS (k=4, m=2), KadDHT, /opengp/storage/1.0.0 & Relay limits
│   ├── core/
│   │   ├── codec.py                   # zfec Reed-Solomon wrapper
│   │   └── serializer.py              # Configurable ActivationSerializer registry
│   ├── p2p/
│   │   ├── identity.py                # Atomic 32-byte Ed25519 peer.key loader/persister
│   │   ├── framing.py                 # 4-byte !I RpcFrame read/write (64 MiB cap) + P2PRpcError
│   │   ├── trio_runner.py             # Dedicated Trio event-loop thread & sync->async bridge
│   │   ├── dht_validator.py           # Strict /storage_index/ JSON manifest validator
│   │   └── node.py                    # P2PNode & P2PRelayServer (TLS 1.3, Relay v2, DCUtR, AutoNAT, KadDHT)
│   ├── storage/
│   │   └── disk.py                    # Atomic volunteer node disk chunk storage
│   ├── proto/                         # Compiled storage_pb2.py stub
│   └── network/
│       ├── services.py                # StorageServicer (local chunk #0 + XOR remote RAID + failover)
│       ├── peer_node.py               # PassivePeerServer daemon, known_peers.json & DHT maintenance
│       └── client.py                  # ActiveNodeClient SDK (DHTMode.CLIENT offload & k-parallel restore)
│
├── tests/
│   ├── test_codec_and_serializer.py   # RS codec & serializer unit tests
│   ├── test_p2p_transport.py          # Ed25519 key persistence, 8 MiB TLS RPC, 2 MiB relay, KadDHT & PeerID spoofing rejection
│   ├── test_dht_and_bugfixes.py       # DHT isolation, persistence, failover, 5 MiB payload & relayed passive peer tests
│   └── test_p2p_pipeline.py           # End-to-end 6-node offload + m=2 dropout + recovery test
│
├── DECISIONS.md                       # Architecture & engineering decision records (ADR-1 .. ADR-7)
├── P2P_MIGRATION_PLAN.md              # py-libp2p migration plan & phase tracker
├── TODO.md                            # Resolved issue tracker & future enhancements
├── main.py                            # CLI: p2p-demo, relay, seed, peer, store-activation, restore-activation
└── pyproject.toml
```

---

## Quick Start & Testing

### Run Automated `py-libp2p` + `KadDHT` Demo
Spins up 6 passive peer servers over `py-libp2p`, offloads an activation checkpoint through a random passive relay, **intentionally kills `m=2` volunteer peers**, and recovers the activation **100% bit-for-bit** from a fresh client:

```bash
uv run python main.py p2p-demo
```

### Run All Test Suites
```bash
.venv/bin/python tests/test_codec_and_serializer.py
.venv/bin/python tests/test_p2p_transport.py
.venv/bin/python tests/test_dht_and_bugfixes.py
.venv/bin/python tests/test_p2p_pipeline.py
```

---

## Multi-Machine LAN / Cross-NAT Deployment

All `--seeds` and `--relays` arguments accept **`py-libp2p` multiaddrs** printed at startup by `relay`, `seed`, and `peer` (for example `/ip4/192.168.1.10/tcp/4001/p2p/12D3KooW...` or `/p2p-circuit/p2p/...`).

### Option A: LAN Cluster (`main.py seed` + `main.py peer`)
1. On **Host A (`192.168.1.10`)**, start the genesis seed (note the printed `listen:` multiaddr):
   ```bash
   .venv/bin/python main.py seed --node-id seed_1 --host 0.0.0.0 --advertise-host 192.168.1.10 --port 4001
   ```
   *(You can also pass `--seeds <other_seed_multiaddr>` to `main.py seed` to bridge multiple seeds and avoid split-brain DHT islands.)*
2. On **Host A / Host B (`192.168.1.20`)**, start remaining passive peers (at least `k + m` total, e.g. 6 peers across different `--port`s and `--dir`s):
   ```bash
   .venv/bin/python main.py peer \
     --node-id peer_2 \
     --host 0.0.0.0 --advertise-host 192.168.1.20 --port 4002 \
     --seeds /ip4/192.168.1.10/tcp/4001/p2p/<SEED_PEER_ID>
   ```

### Option B: Peers Behind NAT (with Public `main.py relay`)
1. On a publicly reachable host (`<RELAY_IP>`), launch the Circuit Relay v2 daemon (or reuse `CentralServer --transport p2p`'s co-hosted relay):
   ```bash
   .venv/bin/python main.py relay --host 0.0.0.0 --advertise-host <RELAY_IP> --port 4001
   ```
2. Start passive peers with `--relays <RELAY_MULTIADDR>` (pass `--port -1` to test strict symmetric-NAT circuit-only operation with zero direct TCP listening sockets):
   ```bash
   .venv/bin/python main.py peer \
     --node-id nat_peer_1 \
     --relays /ip4/<RELAY_IP>/tcp/4001/p2p/<RELAY_PEER_ID> \
     --seeds /ip4/<RELAY_IP>/tcp/4001/p2p/<RELAY_PEER_ID>/p2p-circuit/p2p/<SEED_PEER_ID>
   ```

### Store & Restore via CLI
```bash
echo "Hello via py-libp2p TLS 1.3 and Reed-Solomon!" > test_input.txt

.venv/bin/python main.py store-activation test_input.txt \
  --checkpoint-id test_chk_1 \
  --seeds /ip4/192.168.1.10/tcp/4001/p2p/<SEED_PEER_ID> \
  --serializer raw

.venv/bin/python main.py restore-activation test_chk_1 \
  --seeds /ip4/192.168.1.20/tcp/4002/p2p/<PEER2_ID> \
  --out restored.txt \
  --serializer raw
```
*(Pass `--psk <secret>` consistently on `relay`, `seed`, `peer`, `store-activation`, and `restore-activation` to restrict swarm admission.)*

---

## Python SDK Usage (`ActiveNodeClient`)

```python
from rs_p2p import ActiveNodeClient

# Connect to passive storage overlay in DHTMode.CLIENT (no inbound port)
client = ActiveNodeClient(
    seed_endpoints=["/ip4/192.168.1.10/tcp/4001/p2p/<SEED_PEER_ID>"],
    relay_addrs=["/ip4/<RELAY_IP>/tcp/4001/p2p/<RELAY_PEER_ID>"],  # optional
)

# 1. Offload checkpoint activation to a random passive relay (passive layer performs RS RAID)
manifest = client.send_checkpoint_activations(
    activation_payload=activation_tensor_bytes,
    checkpoint_id="chk_stage2_step42",
    k=4,
    m=2,
    serializer_name="tensor",
    metadata={"shape": [1, 64, 4096], "dtype": "float32", "sequence_id": "prompt_102"},
)

# 2. Restoring active node pulls k surviving shards directly in parallel
restored_tensor, meta = client.receive_backup("chk_stage2_step42", serializer_name="tensor")
print(f"Recovered tensor for {meta['sequence_id']}, shape={meta['shape']}")

client.close()
```
