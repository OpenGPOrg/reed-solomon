"""Phase 1 tests for src/rs_p2p/p2p/: TLS 1.3, Trio bridge, Circuit Relay v2, and KadDHT."""

from __future__ import annotations

import json
import os
from pathlib import Path
import shutil
import stat
import sys
import tempfile
import threading
import time

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

from libp2p.crypto.ed25519 import create_new_key_pair
from libp2p.peer.id import ID

from rs_p2p.p2p import (
    P2PNode,
    P2PNodeConfig,
    P2PRelayServer,
    P2PRpcError,
    default_relay_limits,
)
from rs_p2p.proto import storage_pb2


def test_ed25519_identity_persistence() -> None:
    tmp_dir = Path(tempfile.mkdtemp(prefix="rs_p2p_id_"))
    key_path = tmp_dir / "peer.key"
    try:
        cfg = P2PNodeConfig(
            role="passive",
            listen_host="127.0.0.1",
            listen_port=0,
            key_path=key_path,
            enable_dht=False,
        )
        n1 = P2PNode(cfg)
        n1.start()
        try:
            pid1 = n1.peer_id
            assert pid1.startswith("12D3KooW") or len(pid1) > 10
            assert key_path.is_file()
            assert stat.S_IMODE(key_path.stat().st_mode) == 0o600
        finally:
            n1.stop()

        n2 = P2PNode(cfg)
        n2.start()
        try:
            assert n2.peer_id == pid1, f"PeerID changed across restart: {n2.peer_id} != {pid1}"
        finally:
            n2.stop()
    finally:
        shutil.rmtree(tmp_dir, ignore_errors=True)
    print("✓ test_ed25519_identity_persistence passed")


def test_tls_rpc_echo_8mib_and_error_handling() -> None:
    server = P2PNode(
        P2PNodeConfig(
            role="passive",
            listen_host="127.0.0.1",
            listen_port=0,
            enable_dht=False,
            max_frame_bytes=10 * 1024 * 1024,
        )
    )
    client = P2PNode(
        P2PNodeConfig(
            role="active",
            listen_host="127.0.0.1",
            listen_port=-1,
            enable_dht=False,
            max_frame_bytes=10 * 1024 * 1024,
        )
    )
    small_client = P2PNode(
        P2PNodeConfig(
            role="active",
            listen_host="127.0.0.1",
            listen_port=-1,
            enable_dht=False,
            max_frame_bytes=1024,
        )
    )

    def _health(raw: bytes) -> bytes:
        _ = storage_pb2.HealthRequest.FromString(raw)
        return storage_pb2.HealthResponse(
            node_id="tls_node_0",
            status="healthy",
            chunk_count=3,
            free_bytes=123456,
        ).SerializeToString()

    def _echo(raw: bytes) -> bytes:
        return raw

    def _boom(_raw: bytes) -> bytes:
        raise RuntimeError("boom inside handler")

    server.register_rpc_handler("GetHealth", _health)
    server.register_rpc_handler("Echo", _echo)
    server.register_rpc_handler("Boom", _boom)

    server.start()
    client.start()
    small_client.start()
    try:
        # 1. Small protobuf round-trip
        resp_raw = client.rpc_call(
            server.peer_id,
            "GetHealth",
            storage_pb2.HealthRequest().SerializeToString(),
            target_addrs=server.listen_addrs,
        )
        health = storage_pb2.HealthResponse.FromString(resp_raw)
        assert health.node_id == "tls_node_0"
        assert health.status == "healthy"
        assert health.chunk_count == 3
        assert health.free_bytes == 123456

        # 2. 8 MiB payload (> 4 MiB legacy gRPC default) round-trip over TLS 1.3
        payload_8m = os.urandom(8 * 1024 * 1024)
        echoed = client.rpc_call(
            server.peer_id,
            "Echo",
            payload_8m,
            target_addrs=server.listen_addrs,
            timeout=30.0,
        )
        assert echoed == payload_8m, "8 MiB TLS payload mismatch"

        # 3. Handler exception -> INTERNAL
        try:
            client.rpc_call(server.peer_id, "Boom", b"x", target_addrs=server.listen_addrs)
            raise AssertionError("Expected P2PRpcError for Boom")
        except P2PRpcError as exc:
            assert exc.error_code == "INTERNAL"
            assert "boom inside handler" in exc.message

        # 4. Unknown method -> INVALID_ARGUMENT
        try:
            client.rpc_call(server.peer_id, "NoSuchMethod", b"x", target_addrs=server.listen_addrs)
            raise AssertionError("Expected P2PRpcError for unknown method")
        except P2PRpcError as exc:
            assert exc.error_code == "INVALID_ARGUMENT"

        # 5. Oversized frame check -> FRAME_TOO_LARGE
        try:
            small_client.rpc_call(
                server.peer_id,
                "Echo",
                b"A" * 2048,
                target_addrs=server.listen_addrs,
            )
            raise AssertionError("Expected P2PRpcError FRAME_TOO_LARGE")
        except P2PRpcError as exc:
            assert exc.error_code == "FRAME_TOO_LARGE"
    finally:
        small_client.stop()
        client.stop()
        server.stop()
    print("✓ test_tls_rpc_echo_8mib_and_error_handling passed")


def test_circuit_relay_v2_relayed_tls_2mib_payload() -> None:
    relay = P2PRelayServer(
        listen_host="127.0.0.1",
        listen_port=0,
        relay_limits=default_relay_limits(),
        enable_dht=False,
    )
    relay.start()

    listener = P2PNode(
        P2PNodeConfig(
            role="passive",
            listen_host="127.0.0.1",
            listen_port=0,
            relay_addrs=[relay.primary_addr],
            enable_dht=False,
            enable_dcutr=False,  # Keep connection strictly relayed over Circuit Relay v2
        )
    )
    dialer = P2PNode(
        P2PNodeConfig(
            role="active",
            listen_host="127.0.0.1",
            listen_port=-1,
            bootstrap_addrs=[relay.primary_addr],
            enable_dht=False,
            enable_dcutr=False,
        )
    )
    listener.register_rpc_handler("echo", lambda raw: raw)

    try:
        listener.start()
        assert listener.relayed_addrs, "Listener failed to obtain Circuit Relay v2 reservation"
        assert "/p2p-circuit/p2p/" in listener.relayed_addrs[0]

        dialer.start()
        payload_2m = os.urandom(2 * 1024 * 1024)  # > 128 KiB default relay limit
        # Pass ONLY relayed_addrs (never listener.listen_addrs)
        echoed = dialer.rpc_call(
            listener.peer_id,
            "echo",
            payload_2m,
            target_addrs=listener.relayed_addrs,
            timeout=30.0,
        )
        assert echoed == payload_2m, "2 MiB relayed TLS payload mismatch"
    finally:
        dialer.stop()
        listener.stop()
        relay.stop()
    print("✓ test_circuit_relay_v2_relayed_tls_2mib_payload passed")


def test_kad_dht_six_localhost_servers_and_client_mode_isolation() -> None:
    nodes: list[P2PNode] = []
    client: P2PNode | None = None
    try:
        for i in range(6):
            bootstrap = [nodes[0].primary_addr] if i > 0 else []
            n = P2PNode(
                P2PNodeConfig(
                    role="passive",
                    listen_host="127.0.0.1",
                    listen_port=0,
                    bootstrap_addrs=bootstrap,
                    enable_dht=True,
                    dht_max_peers_per_subnet=0,
                )
            )
            n.start()
            nodes.append(n)

        # Allow peer discovery across all 6 localhost server nodes
        seed_bytes = ID.from_string(nodes[0].peer_id).to_bytes()
        for n in nodes[1:]:
            n.dht_find_closest_peers(seed_bytes, count=20, timeout=10.0)
        time.sleep(0.2)

        # Verify max_peers_per_subnet=0 allows >2 localhost peers in routing tables
        rt_sizes = [len(n.dht_routing_table_peers()) for n in nodes]
        assert max(rt_sizes) > 2, f"Expected >2 peers in localhost routing tables, got {rt_sizes}"

        # Boot Client-Mode node (role="active", listen_port=-1, DHTMode.CLIENT)
        client = P2PNode(
            P2PNodeConfig(
                role="active",
                listen_host="127.0.0.1",
                listen_port=-1,
                bootstrap_addrs=[nodes[0].primary_addr],
                enable_dht=True,
                dht_max_peers_per_subnet=0,
            )
        )
        client.start()

        manifest = {
            "checkpoint_id": "chk_phase1",
            "k": 4,
            "m": 2,
            "original_length": 4096,
            "chunks": [{"chunk_index": 0, "peer_id": nodes[0].peer_id}],
            "updated_at": time.time(),
        }
        manifest_bytes = json.dumps(manifest).encode("utf-8")
        key = "/storage_index/chk_phase1"

        nodes[0].dht_put_value(key, manifest_bytes, timeout=15.0)

        got_from_server = nodes[4].dht_get_value(key, timeout=15.0)
        assert got_from_server == manifest_bytes, "Server DHT get mismatch"

        got_from_client = client.dht_get_value(key, timeout=15.0)
        assert got_from_client == manifest_bytes, "Client-Mode DHT get mismatch"

        # Verify StorageManifestValidator rejects invalid manifest payloads
        try:
            nodes[0].dht_put_value("/storage_index/bad", b"not-json", timeout=10.0)
            raise AssertionError("Expected ValueError for invalid manifest")
        except ValueError:
            pass

        # Verify Client-Mode node did NOT enter any passive routing table
        for idx, n in enumerate(nodes):
            rt_peers = n.dht_routing_table_peers()
            assert client.peer_id not in rt_peers, (
                f"Client-Mode node leaked into passive node {idx} routing table!"
            )
    finally:
        if client is not None:
            client.stop()
        for n in reversed(nodes):
            try:
                n.stop()
            except Exception:
                pass

    alive_p2p = [
        t.name for t in threading.enumerate() if t.is_alive() and t.name.startswith("p2p-")
    ]
    assert not alive_p2p, f"Dangling p2p Trio threads after shutdown: {alive_p2p}"
    print("✓ test_kad_dht_six_localhost_servers_and_client_mode_isolation passed")


def test_tls_rejects_tampered_peer_id() -> None:
    victim = P2PNode(
        P2PNodeConfig(
            role="passive",
            listen_host="127.0.0.1",
            listen_port=0,
            enable_dht=False,
        )
    )
    dialer = P2PNode(
        P2PNodeConfig(
            role="active",
            listen_host="127.0.0.1",
            listen_port=-1,
            enable_dht=False,
        )
    )
    victim.register_rpc_handler(
        "GetHealth",
        lambda _raw: storage_pb2.HealthResponse(
            node_id="victim",
            status="healthy",
            chunk_count=0,
            free_bytes=1024,
        ).SerializeToString(),
    )

    victim.start()
    dialer.start()
    try:
        wrong_kp = create_new_key_pair()
        wrong_pid = str(ID.from_pubkey(wrong_kp.public_key))
        assert wrong_pid != victim.peer_id
        spoofed_addr = victim.listen_addrs[0].split("/p2p/")[0] + f"/p2p/{wrong_pid}"

        req_bytes = storage_pb2.HealthRequest().SerializeToString()
        rejected = False
        try:
            dialer.rpc_call(
                wrong_pid,
                "GetHealth",
                req_bytes,
                target_addrs=[spoofed_addr],
                timeout=5.0,
            )
        except P2PRpcError as exc:
            assert exc.error_code == "UNAVAILABLE", f"Expected UNAVAILABLE, got {exc.error_code}"
            rejected = True
        assert rejected, "Expected TLS handshake to reject spoofed/tampered PeerID"
        assert victim.peer_id not in dialer.connected_peers()

        # Genuine PeerID + multiaddrs still succeeds cleanly
        ok_raw = dialer.rpc_call(
            victim.peer_id,
            "GetHealth",
            req_bytes,
            target_addrs=victim.listen_addrs,
            timeout=5.0,
        )
        health = storage_pb2.HealthResponse.FromString(ok_raw)
        assert health.status == "healthy"
    finally:
        dialer.stop()
        victim.stop()

    alive_p2p = [
        t.name for t in threading.enumerate() if t.is_alive() and t.name.startswith("p2p-")
    ]
    assert not alive_p2p, f"Dangling p2p Trio threads after shutdown: {alive_p2p}"
    print("✓ test_tls_rejects_tampered_peer_id passed")


def main() -> None:
    test_ed25519_identity_persistence()
    test_tls_rpc_echo_8mib_and_error_handling()
    test_circuit_relay_v2_relayed_tls_2mib_payload()
    test_kad_dht_six_localhost_servers_and_client_mode_isolation()
    test_tls_rejects_tampered_peer_id()
    print("\nAll Phase 1 py-libp2p transport tests passed!")


if __name__ == "__main__":
    main()
