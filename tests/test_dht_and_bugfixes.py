"""Unit & integration tests covering DiskStorage, py-libp2p KadDHT, NAT Relay, and passive RAID."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
import shutil
import socket
import sys
import tempfile
import threading
import time

from libp2p.crypto.ed25519 import create_new_key_pair
from libp2p.peer.id import ID

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

from rs_p2p.config import NS_STORAGE_INDEX
from rs_p2p.network.client import ActiveNodeClient
from rs_p2p.network.peer_node import PassivePeerServer
from rs_p2p.p2p import P2PRelayServer, default_relay_limits, make_dht_target_key
from rs_p2p.storage.disk import DiskStorage


def _random_peer_id() -> str:
    kp = create_new_key_pair()
    return str(ID.from_pubkey(kp.public_key))


def _sha256_int(value: str) -> int:
    return int.from_bytes(hashlib.sha256(value.encode("utf-8")).digest(), "big")


def test_atomic_disk_storage() -> None:
    temp_dir = Path(tempfile.mkdtemp(prefix="rs_disk_test_"))
    try:
        disk = DiskStorage(temp_dir, node_id="disk_test")
        written = disk.write_chunk("chk_1_chunk_0", b"hello-world")
        assert written == 11
        assert disk.read_chunk("chk_1_chunk_0") == b"hello-world"
        assert disk.has_chunk("chk_1_chunk_0") == (True, 11)
        assert list(temp_dir.glob("*.tmp")) == []

        disk.write_chunk("chk_1_chunk_0", b"updated-bytes")
        assert disk.read_chunk("chk_1_chunk_0") == b"updated-bytes"
        assert list(temp_dir.glob("*.tmp")) == []

        for bad_id in ("", ".", "..", "..."):
            try:
                disk.write_chunk(bad_id, b"x")
                raise AssertionError(f"Expected ValueError for bad chunk_id {bad_id!r}")
            except ValueError:
                pass
    finally:
        shutil.rmtree(temp_dir, ignore_errors=True)
    print("✓ test_atomic_disk_storage passed")


def test_active_client_does_not_pollute_routing_table() -> None:
    temp_dir = Path(tempfile.mkdtemp(prefix="rs_pollution_test_"))
    peers = []
    client = None
    try:
        p0 = PassivePeerServer("p0", host="127.0.0.1", port=0, storage_dir=temp_dir / "p0")
        p0.start()
        p1 = PassivePeerServer("p1", host="127.0.0.1", port=0, storage_dir=temp_dir / "p1")
        p1.start(seed_endpoints=[p0.primary_addr])
        peers.extend([p0, p1])

        client = ActiveNodeClient(seed_endpoints=[p0.primary_addr], client_node_id="active_client_1")
        # Exercise DHT queries & storage from Client Mode
        client.send_checkpoint_activations(
            activation_payload=b"CLIENT_ISOLATION_PAYLOAD_" * 16,
            checkpoint_id="chk_client_isolation",
            k=1,
            m=1,
            serializer_name="raw",
        )
        restored, _ = client.receive_backup("chk_client_isolation", serializer_name="raw")
        assert restored == b"CLIENT_ISOLATION_PAYLOAD_" * 16

        # Even if client tries direct FIND_NODE / PUT_VALUE queries, it must not enter passive K-buckets
        client.p2p.dht_find_closest_peers(make_dht_target_key("probe"), count=10)
        valid_passive_ids = {p0.peer_id, p1.peer_id}
        for p in peers:
            assert p.p2p is not None
            rt_peers = p.p2p.dht_routing_table_peers()
            assert client.p2p.peer_id not in rt_peers
            assert set(rt_peers).issubset(valid_passive_ids)
    finally:
        if client is not None:
            client.close()
        for p in peers:
            p.stop()
        shutil.rmtree(temp_dir, ignore_errors=True)
    print("✓ test_active_client_does_not_pollute_routing_table passed")


def test_seed_restart_persistence_and_republish() -> None:
    temp_dir = Path(tempfile.mkdtemp(prefix="rs_seed_restart_"))
    peers = []
    clients = []
    try:
        k, m = 4, 2
        total_peers = k + m + 1  # Keep k+m peers online even while seed is stopped

        seed_addr = ""
        for i in range(total_peers):
            p = PassivePeerServer(
                f"persist_node_{i}",
                host="127.0.0.1",
                port=0,
                storage_dir=temp_dir / f"persist_node_{i}",
                refresh_interval=0.35,
                republish_interval=0.45,
            )
            p.start(seed_endpoints=[seed_addr] if i > 0 else [])
            if i == 0:
                seed_addr = p.primary_addr
            peers.append(p)

        time.sleep(0.4)
        seed_port = peers[0].port
        orig_seed_pid = peers[0].peer_id
        seed_dir = temp_dir / "persist_node_0"

        c1 = ActiveNodeClient(seed_endpoints=[seed_addr], client_node_id="c1")
        clients.append(c1)
        payload1 = b"CHECKPOINT_BEFORE_SEED_RESTART_" * 100
        c1.send_checkpoint_activations(
            activation_payload=payload1,
            checkpoint_id="chk_before_restart",
            k=k,
            m=m,
            serializer_name="raw",
        )

        # Stop the seed node (peer 0) and verify persistence files
        peers[0].stop()
        assert (seed_dir / "peer.key").is_file()
        assert (seed_dir / "values.json").is_file()
        assert (seed_dir / "known_peers.json").is_file()

        # Store a second checkpoint while seed is offline via peer 1
        c2 = ActiveNodeClient(seed_endpoints=[peers[1].primary_addr], client_node_id="c2")
        clients.append(c2)
        payload2 = b"CHECKPOINT_WHILE_SEED_DOWN_" * 100
        c2.send_checkpoint_activations(
            activation_payload=payload2,
            checkpoint_id="chk_while_down",
            k=k,
            m=m,
            serializer_name="raw",
        )

        # Restart seed node on same port with empty seed_endpoints — reloads peer.key, values & known peers
        restarted_seed = PassivePeerServer(
            "persist_node_0",
            host="127.0.0.1",
            port=seed_port,
            storage_dir=seed_dir,
            refresh_interval=0.35,
            republish_interval=0.45,
        )
        peers[0] = restarted_seed
        restarted_seed.start(seed_endpoints=[])

        assert restarted_seed.peer_id == orig_seed_pid
        assert restarted_seed.p2p is not None
        assert len(restarted_seed.p2p.dht_routing_table_peers()) >= 1
        assert restarted_seed.dht_local_get_manifest("chk_before_restart") is not None

        # Fresh client connecting ONLY to restarted seed must restore BOTH checkpoints
        c3 = ActiveNodeClient(seed_endpoints=[restarted_seed.primary_addr], client_node_id="c3")
        clients.append(c3)
        r1, _ = c3.receive_backup("chk_before_restart", serializer_name="raw")
        r2, _ = c3.receive_backup("chk_while_down", serializer_name="raw")
        assert r1 == payload1
        assert r2 == payload2

        # Wait up to ~3.0s for surviving peers to republish chk_while_down to restarted seed
        deadline = time.time() + 3.0
        replicated = False
        while time.time() < deadline:
            if restarted_seed.dht_local_get_manifest("chk_while_down") is not None:
                replicated = True
                break
            time.sleep(0.15)
        assert replicated, "Expected surviving nodes to republish chk_while_down to restarted seed"
    finally:
        for c in clients:
            c.close()
        for p in peers:
            p.stop()
        shutil.rmtree(temp_dir, ignore_errors=True)
    print("✓ test_seed_restart_persistence_and_republish passed")


def test_passive_raid_offload_local_chunk_and_failover() -> None:
    temp_dir = Path(tempfile.mkdtemp(prefix="rs_failover_test_"))
    peers = []
    client = None
    try:
        k, m = 4, 2
        total_peers = 7  # 1 extra healthy peer for dispersal failover
        seed_addr = ""
        for i in range(total_peers):
            p = PassivePeerServer(
                f"raid_peer_{i}",
                host="127.0.0.1",
                port=0,
                storage_dir=temp_dir / f"raid_peer_{i}",
            )
            p.start(seed_endpoints=[seed_addr] if i > 0 else [])
            if i == 0:
                seed_addr = p.primary_addr
            peers.append(p)
        time.sleep(0.4)

        client = ActiveNodeClient(seed_endpoints=[seed_addr], client_node_id="active_failover")

        # 1. Relay failover: pass dead preferred multiaddr -> client falls back to live passive peer
        dead_pid = _random_peer_id()
        dead_addr = f"/ip4/127.0.0.1/tcp/1/p2p/{dead_pid}"
        payload = b"FAILOVER_CHECKPOINT_BYTES_" * 200
        manifest = client.send_checkpoint_activations(
            activation_payload=payload,
            checkpoint_id="chk_relay_failover",
            k=k,
            m=m,
            serializer_name="raw",
            prefer_passive_node=dead_addr,
        )
        coord_pid = manifest["coordinator_peer_id"]
        assert coord_pid != dead_pid
        assert manifest["chunks"][0]["peer_id"] == coord_pid
        assert len({c["peer_id"] for c in manifest["chunks"]}) == k + m

        coord_peer = next(p for p in peers if p.peer_id == coord_pid)
        assert coord_peer.storage.has_chunk("chk_relay_failover_chunk_0")[0]

        # 2. Load balancing across relays on repeated checkpoints
        coordinators = set()
        for j in range(6):
            mf = client.send_checkpoint_activations(
                activation_payload=payload,
                checkpoint_id=f"chk_lb_{j}",
                k=k,
                m=m,
                serializer_name="raw",
            )
            coordinators.add(mf["coordinator_peer_id"])
        assert len(coordinators) >= 2, f"Expected random relay distribution, got only {coordinators}"

        # 3. Dispersal failover inside passive coordinator:
        # Simulate disk failure on the closest remote peer while it remains DHT-reachable.
        chk_failover_id = "chk_dispersal_failover"
        chk_hash = _sha256_int(chk_failover_id)
        failing_peer = min(
            peers[1:],
            key=lambda p: _sha256_int(p.peer_id) ^ chk_hash,
        )
        orig_write_chunk = failing_peer.storage.write_chunk

        def failing_write_chunk(chunk_id: str, data: bytes) -> int:
            raise OSError("simulated disk full")

        failing_peer.storage.write_chunk = failing_write_chunk  # type: ignore[method-assign]
        try:
            mf_failover = client.send_checkpoint_activations(
                activation_payload=payload,
                checkpoint_id=chk_failover_id,
                k=k,
                m=m,
                serializer_name="raw",
                prefer_passive_node=peers[0].primary_addr,
            )
            used_pids = {c["peer_id"] for c in mf_failover["chunks"]}
            assert len(used_pids) == k + m
            assert failing_peer.peer_id not in used_pids
        finally:
            failing_peer.storage.write_chunk = orig_write_chunk  # type: ignore[method-assign]

        restored, _ = client.receive_backup(chk_failover_id, serializer_name="raw")
        assert restored == payload
    finally:
        if client is not None:
            client.close()
        for p in peers:
            p.stop()
        shutil.rmtree(temp_dir, ignore_errors=True)
    print("✓ test_passive_raid_offload_local_chunk_and_failover passed")


def test_large_payload_exceeding_4mb_and_fast_early_restore() -> None:
    temp_dir = Path(tempfile.mkdtemp(prefix="rs_large_fast_"))
    peers = []
    client = None
    stall_sock = None
    stall_stop = threading.Event()
    accepted_conns = []
    try:
        k, m = 4, 2
        seed_addr = ""
        for i in range(k + m):
            p = PassivePeerServer(
                f"large_node_{i}",
                host="127.0.0.1",
                port=0,
                storage_dir=temp_dir / f"large_node_{i}",
            )
            p.start(seed_endpoints=[seed_addr] if i > 0 else [])
            if i == 0:
                seed_addr = p.primary_addr
            peers.append(p)
        time.sleep(0.4)

        client = ActiveNodeClient(seed_endpoints=[seed_addr], client_node_id="active_large")

        # 5 MiB payload exceeds legacy 4 MiB gRPC message limit
        big_payload = (b"LARGE_TENSOR_SLICE_0123456789ABCDEF" * ((5 * 1024 * 1024) // 35 + 1))[
            : 5 * 1024 * 1024
        ]
        client.send_checkpoint_activations(
            activation_payload=big_payload,
            checkpoint_id="chk_5mb",
            k=k,
            m=m,
            serializer_name="raw",
        )
        restored_big, _ = client.receive_backup("chk_5mb", serializer_name="raw")
        assert hashlib.sha256(restored_big).digest() == hashlib.sha256(big_payload).digest()

        # Early termination must not wait for stalled peers (dial_timeout)
        stall_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        stall_sock.bind(("127.0.0.1", 0))
        stall_sock.listen(8)
        stall_port = stall_sock.getsockname()[1]

        def _accept_and_stall() -> None:
            stall_sock.settimeout(0.2)
            while not stall_stop.is_set():
                try:
                    conn, _ = stall_sock.accept()
                    accepted_conns.append(conn)
                except socket.timeout:
                    continue
                except OSError:
                    break

        t = threading.Thread(target=_accept_and_stall, daemon=True)
        t.start()

        small_payload = b"FAST_EARLY_RESTORE_DATA_" * 50
        fast_mf = client.send_checkpoint_activations(
            activation_payload=small_payload,
            checkpoint_id="chk_fast_base",
            k=k,
            m=m,
            serializer_name="raw",
        )
        stalled_mf = dict(fast_mf)
        stalled_mf["checkpoint_id"] = "chk_fast_stalled"
        stalled_mf["updated_at"] = time.time()
        stalled_chunks = [dict(c) for c in fast_mf["chunks"]]
        for stalled_idx in (0, 1):
            fake_pid = _random_peer_id()
            fake_addr = f"/ip4/127.0.0.1/tcp/{stall_port}/p2p/{fake_pid}"
            stalled_chunks[stalled_idx]["peer_id"] = fake_pid
            stalled_chunks[stalled_idx]["addrs"] = [fake_addr]
            stalled_chunks[stalled_idx]["endpoint"] = fake_addr
        stalled_mf["chunks"] = stalled_chunks

        assert peers[0].p2p is not None
        peers[0].p2p.dht_put_value(
            f"/{NS_STORAGE_INDEX}/chk_fast_stalled",
            json.dumps(stalled_mf).encode("utf-8"),
        )

        t0 = time.monotonic()
        restored_fast, _ = client.receive_backup("chk_fast_stalled", serializer_name="raw")
        elapsed = time.monotonic() - t0
        assert restored_fast == small_payload
        assert elapsed < 3.0, f"receive_backup hung on stalled peers: {elapsed:.2f}s"
    finally:
        stall_stop.set()
        if client is not None:
            client.close()
        for conn in accepted_conns:
            try:
                conn.close()
            except OSError:
                pass
        if stall_sock is not None:
            stall_sock.close()
        for p in peers:
            p.stop()
        shutil.rmtree(temp_dir, ignore_errors=True)
    print("✓ test_large_payload_exceeding_4mb_and_fast_early_restore passed")


def test_relayed_passive_peer_store_and_restore() -> None:
    temp_dir = Path(tempfile.mkdtemp(prefix="rs_relay_passive_"))
    relay = None
    peers = []
    client = None
    restorer = None
    try:
        k, m = 4, 2
        relay = P2PRelayServer(
            listen_host="127.0.0.1",
            listen_port=0,
            relay_limits=default_relay_limits(),
            enable_dht=False,
        )
        relay.start()

        seed_addr = ""
        for i in range(5):
            p = PassivePeerServer(
                f"direct_peer_{i}",
                host="127.0.0.1",
                port=0,
                storage_dir=temp_dir / f"direct_peer_{i}",
            )
            p.start(seed_endpoints=[seed_addr] if i > 0 else [])
            if i == 0:
                seed_addr = p.primary_addr
            peers.append(p)

        # Peer 5 reserves on Circuit Relay v2 and connects via relay
        relayed_peer = PassivePeerServer(
            "relayed_peer_5",
            host="127.0.0.1",
            port=0,
            storage_dir=temp_dir / "relayed_peer_5",
            relay_addrs=[relay.primary_addr],
            enable_dcutr=False,
        )
        relayed_peer.start(seed_endpoints=[])
        peers.append(relayed_peer)
        assert relayed_peer.relayed_addrs, "Relayed passive peer failed Circuit Relay reservation"
        assert peers[0].p2p is not None
        peers[0].p2p.connect_peer(relayed_peer.relayed_addrs[0], add_to_dht=True)
        time.sleep(0.4)

        client = ActiveNodeClient(
            seed_endpoints=[seed_addr],
            relay_addrs=[relay.primary_addr],
            client_node_id="relay_client",
            enable_dcutr=False,
        )
        payload = b"RELAYED_PASSIVE_TENSOR_DATA_" * 2048
        manifest = client.send_checkpoint_activations(
            activation_payload=payload,
            checkpoint_id="chk_relayed_raid",
            k=k,
            m=m,
            serializer_name="raw",
        )
        assert len({c["peer_id"] for c in manifest["chunks"]}) == k + m

        # Kill 2 direct peers so the relayed peer MUST serve one of the surviving k=4 shards
        peers[0].stop()
        peers[1].stop()
        time.sleep(0.2)

        restorer = ActiveNodeClient(
            seed_endpoints=[peers[2].primary_addr],
            relay_addrs=[relay.primary_addr],
            client_node_id="relay_restorer",
            enable_dcutr=False,
        )
        restored, _ = restorer.receive_backup("chk_relayed_raid", serializer_name="raw")
        assert restored == payload
    finally:
        if client is not None:
            client.close()
        if restorer is not None:
            restorer.close()
        for p in peers:
            p.stop()
        if relay is not None:
            relay.stop()
        shutil.rmtree(temp_dir, ignore_errors=True)
    print("✓ test_relayed_passive_peer_store_and_restore passed")


def test_ipv6_passive_cluster_active_client_and_relay() -> None:
    from rs_p2p.proto import storage_pb2

    temp_dir = Path(tempfile.mkdtemp(prefix="rs_ipv6_cluster_"))
    relay = None
    neg1 = None
    peers = []
    client = None
    restorer = None
    try:
        # ActiveNodeClient must reject malformed /ip4/<ipv6> seed multiaddrs fail-fast
        bad_pid = _random_peer_id()
        try:
            ActiveNodeClient(seed_endpoints=[f"/ip4/2402:d000::1/tcp/4001/p2p/{bad_pid}"])
            raise AssertionError("Expected ValueError for /ip4/<ipv6> seed multiaddr")
        except ValueError:
            pass

        k, m = 4, 2
        relay = P2PRelayServer(
            listen_host="0.0.0.0",
            listen_port=0,
            advertise_host="::1",
            relay_limits=default_relay_limits(),
            enable_dht=False,
        )
        relay.start()
        assert relay.primary_addr.startswith("/ip6/::1/tcp/"), relay.primary_addr

        # Peer 0 (seed): 0.0.0.0 -> :: wildcard upgrade with advertise_host=::1
        p0 = PassivePeerServer(
            "ipv6_peer_0",
            host="0.0.0.0",
            port=0,
            advertise_host="::1",
            storage_dir=temp_dir / "ipv6_peer_0",
        )
        p0.start(seed_endpoints=[])
        peers.append(p0)
        assert p0.primary_addr.startswith("/ip6/::1/tcp/"), p0.primary_addr

        # Peer 1: explicit :: bind with advertise_host=::1
        p1 = PassivePeerServer(
            "ipv6_peer_1",
            host="::",
            port=0,
            advertise_host="::1",
            storage_dir=temp_dir / "ipv6_peer_1",
        )
        p1.start(seed_endpoints=[p0.primary_addr])
        peers.append(p1)
        assert p1.primary_addr.startswith("/ip6/::1/tcp/"), p1.primary_addr

        # Peers 2..4: direct ::1 bind
        for i in (2, 3, 4):
            p = PassivePeerServer(
                f"ipv6_peer_{i}",
                host="::1",
                port=0,
                storage_dir=temp_dir / f"ipv6_peer_{i}",
            )
            p.start(seed_endpoints=[p0.primary_addr])
            peers.append(p)
            assert p.primary_addr.startswith("/ip6/::1/tcp/"), p.primary_addr

        # Peer 5: passive peer reserving on IPv6 Circuit Relay v2 (port=0 matches test_relayed_passive_peer_store_and_restore)
        p5 = PassivePeerServer(
            "ipv6_peer_5_relayed",
            host="::1",
            port=0,
            storage_dir=temp_dir / "ipv6_peer_5_relayed",
            relay_addrs=[relay.primary_addr],
            enable_dcutr=False,
        )
        p5.start(seed_endpoints=[])
        peers.append(p5)
        assert p5.relayed_addrs, "IPv6 relayed passive peer failed reservation"
        assert p5.relayed_addrs[0].startswith("/ip6/::1/tcp/"), p5.relayed_addrs
        assert "/p2p-circuit/p2p/" in p5.relayed_addrs[0]
        assert p0.p2p is not None
        p0.p2p.connect_peer(p5.relayed_addrs[0], add_to_dht=True)
        time.sleep(0.4)

        # Bootstrap ActiveNodeClient using uncompressed IPv6 seed variant
        expanded_seed = p0.primary_addr.replace("/ip6/::1/", "/ip6/0:0:0:0:0:0:0:1/", 1)
        client = ActiveNodeClient(
            seed_endpoints=[expanded_seed],
            relay_addrs=[relay.primary_addr],
            client_node_id="ipv6_client",
            enable_dcutr=False,
        )
        assert client.seed_endpoints[0] == p0.primary_addr

        # Verify strict port=-1 passive peer works over IPv6 Circuit Relay v2 (zero direct TCP sockets)
        neg1 = PassivePeerServer(
            "ipv6_port_neg1",
            host="0.0.0.0",
            port=-1,
            storage_dir=temp_dir / "ipv6_port_neg1",
            relay_addrs=[relay.primary_addr],
            enable_dcutr=False,
        )
        neg1.start(seed_endpoints=[])
        assert neg1.listen_addrs == [], neg1.listen_addrs
        assert neg1.relayed_addrs and neg1.relayed_addrs[0].startswith("/ip6/::1/tcp/"), (
            neg1.relayed_addrs
        )
        health_raw = client.p2p.rpc_call(
            neg1.peer_id,
            "GetHealth",
            storage_pb2.HealthRequest().SerializeToString(),
            target_addrs=neg1.relayed_addrs,
            timeout=15.0,
        )
        health = storage_pb2.HealthResponse.FromString(health_raw)
        assert health.node_id == "ipv6_port_neg1" and health.status == "healthy", health

        payload = b"IPV6_PASSIVE_CLUSTER_DATA_" * 512
        manifest = client.send_checkpoint_activations(
            activation_payload=payload,
            checkpoint_id="chk_ipv6_cluster",
            k=k,
            m=m,
            serializer_name="raw",
        )
        assert len(manifest["chunks"]) == k + m
        assert len({c["peer_id"] for c in manifest["chunks"]}) == k + m
        for chk in manifest["chunks"]:
            assert chk["endpoint"].startswith("/ip6/::1/"), f"Bad chunk endpoint: {chk}"
            assert "/ip4/" not in chk["endpoint"] and "/ip6/::/" not in chk["endpoint"]
            for addr in chk["addrs"]:
                assert addr.startswith("/ip6/::1/"), f"Bad chunk addr: {addr}"
                assert "/ip4/" not in addr and "/ip6/::/" not in addr

        # Kill m=2 peers (including seed p0 and p1) so IPv6 relayed peer MUST serve a shard
        peers[0].stop()
        peers[1].stop()
        time.sleep(0.2)

        restorer = ActiveNodeClient(
            seed_endpoints=[peers[2].primary_addr],
            relay_addrs=[relay.primary_addr],
            client_node_id="ipv6_restorer",
            enable_dcutr=False,
        )
        restored, _ = restorer.receive_backup("chk_ipv6_cluster", serializer_name="raw")
        assert restored == payload
    finally:
        if client is not None:
            client.close()
        if restorer is not None:
            restorer.close()
        if neg1 is not None:
            neg1.stop()
        for p in peers:
            p.stop()
        if relay is not None:
            relay.stop()
        shutil.rmtree(temp_dir, ignore_errors=True)

    alive_p2p = [
        t.name for t in threading.enumerate() if t.is_alive() and t.name.startswith("p2p-")
    ]
    assert not alive_p2p, f"Dangling p2p Trio threads after shutdown: {alive_p2p}"
    print("✓ test_ipv6_passive_cluster_active_client_and_relay passed")


def test_all_nat_relayed_port_neg1_cluster_and_psk() -> None:
    from rs_p2p.proto import storage_pb2

    temp_dir = Path(tempfile.mkdtemp(prefix="rs_all_nat_psk_"))
    relay = None
    peers = []
    client = None
    restorer = None
    test_psk = "0123456789abcdef" * 4  # 32-byte (64-hex-char) swarm PSK
    try:
        k, m = 4, 2
        relay = P2PRelayServer(
            listen_host="127.0.0.1",
            listen_port=0,
            relay_limits=default_relay_limits(),
            psk=test_psk,
            enable_dht=False,
        )
        relay.start()

        # Spin up 6 passive peers ALL with port=-1 (zero direct TCP sockets anywhere)
        seed_circuit = ""
        for i in range(k + m):
            p = PassivePeerServer(
                f"nat_neg1_{i}",
                host="0.0.0.0",
                port=-1,
                storage_dir=temp_dir / f"nat_neg1_{i}",
                relay_addrs=[relay.primary_addr],
                psk=test_psk,
                enable_dcutr=False,
                rpc_timeout=35.0,
                dht_timeout=22.0,
                startup_timeout=28.0,
            )
            assert p.rpc_timeout == 35.0 and p.storage_servicer.chunk_timeout == 35.0
            assert p.dht_timeout == 22.0 and p.storage_servicer.dht_timeout == 22.0
            assert p.startup_timeout == 28.0
            p.start(
                seed_endpoints=[seed_circuit] if i > 0 else [],
                relay_addrs=[relay.primary_addr],
            )
            assert p.listen_addrs == [], f"Expected no direct listen addrs on {p.node_id_str}"
            assert p.relayed_addrs and "/p2p-circuit/p2p/" in p.relayed_addrs[0]
            if i == 0:
                seed_circuit = p.relayed_addrs[0]
            peers.append(p)

        # Wait well past Identify completion and verify /p2p-circuit addrs were NOT wiped
        time.sleep(0.5)
        assert peers[0].p2p is not None
        for i in range(1, k + m):
            p0_addrs = peers[0].p2p.get_peer_addrs(peers[i].peer_id)
            assert p0_addrs, f"Seed peerstore wiped addrs for NAT peer {i}"
            assert any("/p2p-circuit/p2p/" in a for a in p0_addrs), (
                f"Expected /p2p-circuit addr for NAT peer {i}, got {p0_addrs}"
            )

        # Multi-hop KadDHT find_peer + direct RPC over /p2p-circuit (no TCP hijack / double-PSK)
        assert peers[1].p2p is not None
        found_p5 = peers[1].p2p.dht_find_peer(peers[5].peer_id)
        assert any("/p2p-circuit/p2p/" in a for a in found_p5), (
            f"KadDHT find_peer missed /p2p-circuit addr for peer 5: {found_p5}"
        )
        health_raw = peers[1].p2p.rpc_call(
            peers[5].peer_id,
            "GetHealth",
            storage_pb2.HealthRequest().SerializeToString(),
            timeout=20.0,
        )
        health = storage_pb2.HealthResponse.FromString(health_raw)
        assert health.node_id == "nat_neg1_5" and health.status == "healthy"

        # ActiveNodeClient must propagate custom timeouts and NOT reserve a relay slot
        client = ActiveNodeClient(
            seed_endpoints=[seed_circuit],
            relay_addrs=[relay.primary_addr],
            psk=test_psk,
            client_node_id="nat_client_psk",
            enable_dcutr=False,
            rpc_timeout=45.0,
            restore_timeout=30.0,
            chunk_timeout=20.0,
            dht_timeout=18.0,
        )
        assert client.rpc_timeout == 45.0
        assert client.restore_timeout == 30.0
        assert client.chunk_timeout == 20.0
        assert client.dht_timeout == 18.0
        assert client.p2p.relayed_addrs == [], (
            f"Outbound-only ActiveNodeClient unexpectedly reserved relay slot: {client.p2p.relayed_addrs}"
        )

        payload = b"ALL_NAT_PORT_NEG1_PSK_RELAYED_" * 512
        manifest = client.send_checkpoint_activations(
            activation_payload=payload,
            checkpoint_id="chk_all_nat_psk",
            k=k,
            m=m,
            serializer_name="raw",
        )
        assert len(manifest["chunks"]) == k + m
        assert len({c["peer_id"] for c in manifest["chunks"]}) == k + m
        for chk in manifest["chunks"]:
            assert "/p2p-circuit/p2p/" in chk["endpoint"], f"Bad endpoint: {chk}"
            assert not chk["endpoint"].startswith("/p2p/"), f"Bare circuit endpoint: {chk}"
            assert "/p2p/" in chk["endpoint"].split("/p2p-circuit", 1)[0], (
                f"Malformed circuit endpoint missing relay peer id: {chk}"
            )
            assert chk["addrs"], f"Empty addrs in chunk manifest: {chk}"
            assert "/p2p-circuit/p2p/" in chk["addrs"][0], f"Bad first addr: {chk}"
            assert not chk["addrs"][0].startswith("/p2p/"), f"Bare first circuit addr: {chk}"
            assert "/p2p/" in chk["addrs"][0].split("/p2p-circuit", 1)[0], (
                f"Malformed circuit addr missing relay peer id: {chk}"
            )

        # Kill m=2 NATted peers (including the NATted seed peer 0)
        peers[0].stop()
        peers[1].stop()
        time.sleep(0.2)

        restorer = ActiveNodeClient(
            seed_endpoints=[peers[2].relayed_addrs[0]],
            relay_addrs=[relay.primary_addr],
            psk=test_psk,
            client_node_id="nat_restorer_psk",
            enable_dcutr=False,
        )
        restored, _ = restorer.receive_backup("chk_all_nat_psk", serializer_name="raw")
        assert restored == payload
    finally:
        if client is not None:
            client.close()
        if restorer is not None:
            restorer.close()
        for p in peers:
            p.stop()
        if relay is not None:
            relay.stop()
        shutil.rmtree(temp_dir, ignore_errors=True)

    alive_p2p = [
        t.name for t in threading.enumerate() if t.is_alive() and t.name.startswith("p2p-")
    ]
    assert not alive_p2p, f"Dangling p2p Trio threads after shutdown: {alive_p2p}"
    print("✓ test_all_nat_relayed_port_neg1_cluster_and_psk passed")


if __name__ == "__main__":
    test_atomic_disk_storage()
    test_active_client_does_not_pollute_routing_table()
    test_seed_restart_persistence_and_republish()
    test_passive_raid_offload_local_chunk_and_failover()
    test_large_payload_exceeding_4mb_and_fast_early_restore()
    test_relayed_passive_peer_store_and_restore()
    test_ipv6_passive_cluster_active_client_and_relay()
    test_all_nat_relayed_port_neg1_cluster_and_psk()
    print("\nAll py-libp2p KadDHT, NAT Relay, and passive-RAID tests passed!")
