"""Reed-Solomon Erasure Coding & Decentralized P2P System CLI.

Supports:
1. p2p-demo: Automated simulation of decentralized Kademlia DHT, gRPC passive nodes,
             checkpoint activation sharding, and node dropouts.
2. seed: Runs a Kademlia DHT bootstrap seed node.
3. peer: Runs a Passive Volunteer Peer Daemon (gRPC storage + DHT node).
4. store-activation: Uploads an activation/file to a passive relay for RAID encoding & storage.
5. restore-activation: Retrieves and recovers activation using any k surviving chunks.
"""

import argparse
import sys
from pathlib import Path

# Add src to Python path
src_dir = Path(__file__).resolve().parent / "src"
if str(src_dir) not in sys.path:
    sys.path.insert(0, str(src_dir))

from rs_p2p import (
    DEFAULT_K,
    DEFAULT_M,
    PassivePeerServer,
    ActiveNodeClient,
)


def run_p2p_demo(k: int = DEFAULT_K, m: int = DEFAULT_M):
    """Automated demonstration of the fully decentralized P2P gRPC architecture."""
    from tests.test_p2p_pipeline import run_integration_test
    run_integration_test()


def main():
    parser = argparse.ArgumentParser(
        description="Reed-Solomon Erasure-Coded P2P Storage & DHT System"
    )
    subparsers = parser.add_subparsers(dest="command", help="Available subcommands")

    # 1. p2p-demo
    subparsers.add_parser("p2p-demo", help="Run automated P2P gRPC + DHT recovery simulation")

    # 2. seed node
    seed_p = subparsers.add_parser("seed", help="Start a Kademlia DHT bootstrap seed node")
    seed_p.add_argument("--node-id", default="seed_bootstrap", help="Unique node identifier")
    seed_p.add_argument("--port", type=int, default=7000, help="Port to bind seed gRPC server")
    seed_p.add_argument("--host", default="0.0.0.0", help="Host interface to bind")
    seed_p.add_argument("--advertise-host", default=None, help="Reachable LAN/WAN host advertised in DHT")
    seed_p.add_argument("--dir", default=None, help="Directory to store chunks & DHT state")

    # 3. passive peer daemon
    peer_p = subparsers.add_parser("peer", help="Run a passive volunteer storage daemon")
    peer_p.add_argument("--node-id", required=True, help="Unique node identifier")
    peer_p.add_argument("--port", type=int, default=7001, help="Port to listen on")
    peer_p.add_argument("--host", default="0.0.0.0", help="Host interface to bind")
    peer_p.add_argument("--advertise-host", default=None, help="Reachable LAN/WAN host advertised in DHT")
    peer_p.add_argument("--seeds", nargs="*", default=["127.0.0.1:7000"], help="Bootstrap seed endpoints")
    peer_p.add_argument("--dir", default=None, help="Directory to store chunks & DHT state")

    # 4. store activation
    store_p = subparsers.add_parser("store-activation", help="Store checkpoint activation via P2P")
    store_p.add_argument("path", help="Path to input activation file")
    store_p.add_argument("--checkpoint-id", default=None, help="Optional checkpoint ID")
    store_p.add_argument("--seeds", nargs="*", default=["127.0.0.1:7000"], help="DHT seed endpoints")
    store_p.add_argument("-k", type=int, default=DEFAULT_K, help="Data chunks (k)")
    store_p.add_argument("-m", type=int, default=DEFAULT_M, help="Parity chunks (m)")
    store_p.add_argument("--serializer", default="tensor", choices=["tensor", "raw", "json"])

    # 5. restore activation
    restore_p = subparsers.add_parser("restore-activation", help="Restore checkpoint activation via P2P")
    restore_p.add_argument("checkpoint_id", help="Checkpoint ID to restore")
    restore_p.add_argument("--seeds", nargs="*", default=["127.0.0.1:7000"], help="DHT seed endpoints")
    restore_p.add_argument("--out", required=True, help="Path to write restored data")
    restore_p.add_argument("--serializer", default="tensor", choices=["tensor", "raw", "json"])

    # 6. public Circuit Relay v2 + Bootstrap daemon
    relay_p = subparsers.add_parser("relay", help="Run a py-libp2p Circuit Relay v2 + Bootstrap node")
    relay_p.add_argument("--host", default="0.0.0.0", help="Host interface to bind")
    relay_p.add_argument("--port", type=int, default=4001, help="TCP port to listen on")
    relay_p.add_argument("--advertise-host", default=None, help="Public IP/hostname advertised in multiaddrs")
    relay_p.add_argument("--dir", default=None, help="Directory to store persistent peer.key")
    relay_p.add_argument("--max-reservations", type=int, default=128, help="Max concurrent relay reservations")
    relay_p.add_argument("--max-circuits", type=int, default=256, help="Max concurrent circuit connections")
    relay_p.add_argument(
        "--max-circuit-bytes",
        type=int,
        default=4 * 1024 * 1024 * 1024,
        help="Max bytes transferred per circuit",
    )
    relay_p.add_argument("--psk", default=None, help="Optional private network PSK")

    args = parser.parse_args()

    if args.command == "p2p-demo":
        run_p2p_demo()
    elif args.command == "seed":
        server = PassivePeerServer(
            node_id_str=args.node_id,
            host=args.host,
            port=args.port,
            storage_dir=args.dir,
            advertise_host=args.advertise_host,
        )
        print(f"Starting DHT Bootstrap Seed Node [{args.node_id}] on {args.host}:{args.port}...")
        server.start()
        try:
            server.wait_for_termination()
        except KeyboardInterrupt:
            server.stop()
    elif args.command == "peer":
        server = PassivePeerServer(
            node_id_str=args.node_id,
            host=args.host,
            port=args.port,
            storage_dir=args.dir,
            advertise_host=args.advertise_host,
        )
        print(f"Starting Volunteer Peer [{args.node_id}] on {args.host}:{args.port}...")
        server.start(seed_endpoints=args.seeds)
        try:
            server.wait_for_termination()
        except KeyboardInterrupt:
            server.stop()
    elif args.command == "store-activation":
        file_path = Path(args.path)
        if not file_path.exists():
            print(f"Error: file not found: {file_path}")
            sys.exit(1)
        data = file_path.read_bytes()
        client = ActiveNodeClient(seed_endpoints=args.seeds)
        manifest = client.send_checkpoint_activations(
            activation_payload=data,
            checkpoint_id=args.checkpoint_id,
            k=args.k,
            m=args.m,
            serializer_name=args.serializer,
            metadata={"filename": file_path.name, "size": len(data)},
        )
        print(f"✓ Checkpoint stored successfully! ID: {manifest['checkpoint_id']}")
        print(f"  Coordinator relay: {manifest.get('coordinator_endpoint')}")
        for chk in manifest.get("chunks", []):
            print(f"  - Chunk #{chk['chunk_index']} ({chk['chunk_type']}) -> {chk['endpoint']}")
        client.close()
    elif args.command == "restore-activation":
        client = ActiveNodeClient(seed_endpoints=args.seeds)
        payload, meta = client.receive_backup(
            checkpoint_id=args.checkpoint_id,
            serializer_name=args.serializer,
        )
        out_path = Path(args.out)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_bytes(payload)
        print(f"✓ Checkpoint restored to: {out_path}")
        print(f"  Metadata: {meta}")
        client.close()
    elif args.command == "relay":
        import time
        from libp2p.relay.circuit_v2.resources import RelayLimits
        from rs_p2p.config import (
            DEFAULT_RELAY_MAX_DURATION_SEC,
            DEFAULT_RELAY_RESERVATION_TTL_SEC,
            VOLUNTEER_STORAGE_DIR,
        )
        from rs_p2p.p2p import P2PRelayServer

        relay_dir = Path(args.dir) if args.dir else (VOLUNTEER_STORAGE_DIR / "relay")
        limits = RelayLimits(
            duration=DEFAULT_RELAY_MAX_DURATION_SEC,
            data=int(args.max_circuit_bytes),
            max_circuit_conns=int(args.max_circuits),
            max_reservations=int(args.max_reservations),
            reservation_ttl=DEFAULT_RELAY_RESERVATION_TTL_SEC,
        )
        relay = P2PRelayServer(
            listen_host=args.host,
            listen_port=args.port,
            advertise_host=args.advertise_host,
            key_path=relay_dir / "peer.key",
            relay_limits=limits,
            psk=args.psk,
        )
        relay.start()
        print(f"Circuit Relay v2 node running (PeerID: {relay.peer_id})")
        for addr in relay.listen_addrs:
            print(f"  - {addr}")
        try:
            while relay.is_running:
                time.sleep(0.5)
        except KeyboardInterrupt:
            relay.stop()
    else:
        parser.print_help()


if __name__ == "__main__":
    main()
