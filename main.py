"""Reed-Solomon Erasure Coding & Decentralized P2P System CLI (py-libp2p + TLS 1.3).

Supports:
1. p2p-demo: Automated simulation of decentralized KadDHT, py-libp2p passive nodes,
             checkpoint activation sharding, and node dropouts.
2. relay: Runs a public py-libp2p Circuit Relay v2 + Bootstrap node.
3. seed: Runs a Passive Volunteer Peer & KadDHT bootstrap seed node.
4. peer: Runs a Passive Volunteer Peer Daemon (py-libp2p storage + KadDHT node).
5. store-activation: Uploads an activation/file to a passive relay for RAID encoding & storage.
6. restore-activation: Retrieves and recovers activation using any k surviving chunks.
"""

import argparse
from pathlib import Path
import sys
import time

# Add src to Python path
src_dir = Path(__file__).resolve().parent / "src"
if str(src_dir) not in sys.path:
    sys.path.insert(0, str(src_dir))

from rs_p2p import (
    DEFAULT_K,
    DEFAULT_M,
    DEFAULT_P2P_PORT,
    DEFAULT_RELAY_PORT,
    ActiveNodeClient,
    PassivePeerServer,
)
from rs_p2p.config import DEFAULT_ENABLE_QUIC


def run_p2p_demo(k: int = DEFAULT_K, m: int = DEFAULT_M):
    """Automated demonstration of the fully decentralized py-libp2p architecture."""
    from tests.test_p2p_pipeline import run_integration_test
    run_integration_test()


def _print_peer_endpoints(label: str, server: PassivePeerServer) -> None:
    print(f"{label} [{server.node_id_str}] running (PeerID: {server.peer_id})")
    for addr in server.listen_addrs:
        print(f"  listen:  {addr}")
    for addr in server.relayed_addrs:
        print(f"  relayed: {addr}")


def main():
    parser = argparse.ArgumentParser(
        description="Reed-Solomon Erasure-Coded P2P Storage & KadDHT System (py-libp2p)"
    )
    subparsers = parser.add_subparsers(dest="command", help="Available subcommands")

    # 1. p2p-demo
    subparsers.add_parser("p2p-demo", help="Run automated py-libp2p + KadDHT recovery simulation")

    # 2. seed node
    seed_p = subparsers.add_parser("seed", help="Start a KadDHT bootstrap seed + passive node")
    seed_p.add_argument("--node-id", default="seed_bootstrap", help="Unique node identifier")
    seed_p.add_argument("--port", type=int, default=DEFAULT_P2P_PORT, help="TCP port to listen on")
    seed_p.add_argument("--host", default="0.0.0.0", help="Host interface to bind (IPv4 or IPv6, e.g. 0.0.0.0 or ::)")
    seed_p.add_argument("--advertise-host", default=None, help="Reachable LAN/WAN host advertised in multiaddrs")
    seed_p.add_argument("--seeds", nargs="*", default=[], help="Optional peer multiaddrs to interconnect seeds")
    seed_p.add_argument("--relays", nargs="*", default=[], help="Optional Circuit Relay v2 multiaddrs")
    seed_p.add_argument("--psk", default=None, help="Optional private network PSK")
    seed_p.add_argument("--dir", default=None, help="Directory to store chunks, peer.key & DHT state")
    seed_p.add_argument(
        "--quic",
        action="store_true",
        default=DEFAULT_ENABLE_QUIC,
        help="Enable QUIC/UDP transport alongside TCP for IPv4/IPv6 DCUtR UDP hole punching",
    )
    seed_p.add_argument(
        "--timeout",
        type=float,
        default=None,
        help="Override RPC/DHT timeout in seconds (default: RS_P2P_* env or config defaults)",
    )

    # 3. passive peer daemon
    peer_p = subparsers.add_parser("peer", help="Run a passive volunteer storage daemon")
    peer_p.add_argument("--node-id", required=True, help="Unique node identifier")
    peer_p.add_argument("--port", type=int, default=DEFAULT_P2P_PORT, help="TCP port to listen on")
    peer_p.add_argument("--host", default="0.0.0.0", help="Host interface to bind (IPv4 or IPv6, e.g. 0.0.0.0 or ::)")
    peer_p.add_argument("--advertise-host", default=None, help="Reachable LAN/WAN host advertised in multiaddrs")
    peer_p.add_argument("--seeds", nargs="*", default=[], help="Bootstrap peer multiaddrs")
    peer_p.add_argument("--relays", nargs="*", default=[], help="Circuit Relay v2 multiaddrs")
    peer_p.add_argument("--psk", default=None, help="Optional private network PSK")
    peer_p.add_argument("--dir", default=None, help="Directory to store chunks, peer.key & DHT state")
    peer_p.add_argument(
        "--quic",
        action="store_true",
        default=DEFAULT_ENABLE_QUIC,
        help="Enable QUIC/UDP transport alongside TCP for IPv4/IPv6 DCUtR UDP hole punching",
    )
    peer_p.add_argument(
        "--timeout",
        type=float,
        default=None,
        help="Override RPC/DHT timeout in seconds (default: RS_P2P_* env or config defaults)",
    )

    # 4. store activation
    store_p = subparsers.add_parser("store-activation", help="Store checkpoint activation via py-libp2p")
    store_p.add_argument("path", help="Path to input activation file")
    store_p.add_argument("--checkpoint-id", default=None, help="Optional checkpoint ID")
    store_p.add_argument("--seeds", nargs="*", default=[], help="Bootstrap passive peer multiaddrs")
    store_p.add_argument("--relays", nargs="*", default=[], help="Optional Circuit Relay v2 multiaddrs")
    store_p.add_argument("--psk", default=None, help="Optional private network PSK")
    store_p.add_argument("-k", type=int, default=DEFAULT_K, help="Data chunks (k)")
    store_p.add_argument("-m", type=int, default=DEFAULT_M, help="Parity chunks (m)")
    store_p.add_argument("--serializer", default="tensor", choices=["tensor", "raw", "json"])
    store_p.add_argument(
        "--quic",
        action="store_true",
        default=DEFAULT_ENABLE_QUIC,
        help="Enable QUIC/UDP transport alongside TCP for IPv4/IPv6 DCUtR UDP hole punching",
    )
    store_p.add_argument(
        "--timeout",
        type=float,
        default=None,
        help="Override store RPC/DHT timeout in seconds (default: RS_P2P_* env or config defaults)",
    )

    # 5. restore activation
    restore_p = subparsers.add_parser("restore-activation", help="Restore checkpoint activation via py-libp2p")
    restore_p.add_argument("checkpoint_id", help="Checkpoint ID to restore")
    restore_p.add_argument("--seeds", nargs="*", default=[], help="Bootstrap passive peer multiaddrs")
    restore_p.add_argument("--relays", nargs="*", default=[], help="Optional Circuit Relay v2 multiaddrs")
    restore_p.add_argument("--psk", default=None, help="Optional private network PSK")
    restore_p.add_argument("--out", required=True, help="Path to write restored data")
    restore_p.add_argument("--serializer", default="tensor", choices=["tensor", "raw", "json"])
    restore_p.add_argument(
        "--quic",
        action="store_true",
        default=DEFAULT_ENABLE_QUIC,
        help="Enable QUIC/UDP transport alongside TCP for IPv4/IPv6 DCUtR UDP hole punching",
    )
    restore_p.add_argument(
        "--timeout",
        type=float,
        default=None,
        help="Override restore/chunk/DHT timeout in seconds (default: RS_P2P_* env or config defaults)",
    )

    # 6. public Circuit Relay v2 + Bootstrap daemon
    relay_p = subparsers.add_parser("relay", help="Run a py-libp2p Circuit Relay v2 + Bootstrap node")
    relay_p.add_argument("--host", default="0.0.0.0", help="Host interface to bind (IPv4 or IPv6, e.g. 0.0.0.0 or ::)")
    relay_p.add_argument("--port", type=int, default=DEFAULT_RELAY_PORT, help="TCP port to listen on")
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
    relay_p.add_argument(
        "--quic",
        action="store_true",
        default=DEFAULT_ENABLE_QUIC,
        help="Enable QUIC/UDP transport alongside TCP for IPv4/IPv6 DCUtR UDP hole punching",
    )

    args = parser.parse_args()

    if args.command == "p2p-demo":
        run_p2p_demo()
    elif args.command == "seed":
        timeout_kwargs = (
            {"rpc_timeout": args.timeout, "dht_timeout": args.timeout}
            if args.timeout is not None
            else {}
        )
        server = PassivePeerServer(
            node_id_str=args.node_id,
            host=args.host,
            port=args.port,
            storage_dir=args.dir,
            advertise_host=args.advertise_host,
            relay_addrs=args.relays,
            psk=args.psk,
            enable_quic=args.quic,
            **timeout_kwargs,
        )
        server.start(seed_endpoints=args.seeds, relay_addrs=args.relays)
        _print_peer_endpoints("KadDHT Bootstrap Seed", server)
        try:
            server.wait_for_termination()
        except KeyboardInterrupt:
            server.stop()
    elif args.command == "peer":
        timeout_kwargs = (
            {"rpc_timeout": args.timeout, "dht_timeout": args.timeout}
            if args.timeout is not None
            else {}
        )
        server = PassivePeerServer(
            node_id_str=args.node_id,
            host=args.host,
            port=args.port,
            storage_dir=args.dir,
            advertise_host=args.advertise_host,
            relay_addrs=args.relays,
            psk=args.psk,
            enable_quic=args.quic,
            **timeout_kwargs,
        )
        server.start(seed_endpoints=args.seeds, relay_addrs=args.relays)
        _print_peer_endpoints("Volunteer Peer", server)
        try:
            server.wait_for_termination()
        except KeyboardInterrupt:
            server.stop()
    elif args.command == "store-activation":
        file_path = Path(args.path)
        if not file_path.exists():
            print(f"Error: file not found: {file_path}")
            sys.exit(1)
        if not args.seeds:
            print("Error: --seeds is required (pass one or more passive peer multiaddrs)")
            sys.exit(1)
        data = file_path.read_bytes()
        timeout_kwargs = (
            {"rpc_timeout": args.timeout, "dht_timeout": args.timeout}
            if args.timeout is not None
            else {}
        )
        client = ActiveNodeClient(
            seed_endpoints=args.seeds,
            relay_addrs=args.relays,
            psk=args.psk,
            enable_quic=args.quic,
            **timeout_kwargs,
        )
        try:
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
                print(
                    f"  - Chunk #{chk['chunk_index']} ({chk['chunk_type']}) -> "
                    f"{chk.get('peer_id', chk.get('endpoint'))}"
                )
        finally:
            client.close()
    elif args.command == "restore-activation":
        if not args.seeds:
            print("Error: --seeds is required (pass one or more passive peer multiaddrs)")
            sys.exit(1)
        timeout_kwargs = (
            {
                "restore_timeout": args.timeout,
                "chunk_timeout": args.timeout,
                "dht_timeout": args.timeout,
            }
            if args.timeout is not None
            else {}
        )
        client = ActiveNodeClient(
            seed_endpoints=args.seeds,
            relay_addrs=args.relays,
            psk=args.psk,
            enable_quic=args.quic,
            **timeout_kwargs,
        )
        try:
            payload, meta = client.receive_backup(
                checkpoint_id=args.checkpoint_id,
                serializer_name=args.serializer,
            )
            out_path = Path(args.out)
            out_path.parent.mkdir(parents=True, exist_ok=True)
            out_path.write_bytes(payload)
            print(f"✓ Checkpoint restored to: {out_path}")
            print(f"  Metadata: {meta}")
        finally:
            client.close()
    elif args.command == "relay":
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
            enable_quic=args.quic,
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
