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
    normalize_multiaddr,
    parse_host_proto,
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


def test_ipv6_multiaddr_helpers_listen_advertise_and_identify() -> None:
    # 1. Unit tests for parse_host_proto
    assert parse_host_proto("127.0.0.1") == ("ip4", "127.0.0.1")
    assert parse_host_proto("0.0.0.0") == ("ip4", "0.0.0.0")
    assert parse_host_proto("::1") == ("ip6", "::1")
    assert parse_host_proto("[::1]") == ("ip6", "::1")
    assert parse_host_proto("0:0:0:0:0:0:0:1") == ("ip6", "::1")
    assert parse_host_proto("2402:D000:a500:2a86:d77c:ae3b:b3e2:1175") == (
        "ip6",
        "2402:d000:a500:2a86:d77c:ae3b:b3e2:1175",
    )
    assert parse_host_proto("relay.example.com", allow_dns=True) == ("dns", "relay.example.com")

    for bad_host in ("", "fe80::1%wlp4s0", "not-an-ip"):
        try:
            parse_host_proto(bad_host)
            raise AssertionError(f"Expected ValueError for host={bad_host!r}")
        except ValueError:
            pass

    # 2. Unit tests for normalize_multiaddr
    sample_pid = str(ID.from_pubkey(create_new_key_pair().public_key))
    assert (
        normalize_multiaddr(
            f"/ip6/2402:D000:a500:2a86:0000:0000:0000:0001/tcp/4001/p2p/{sample_pid}",
            require_peer_id=True,
        )
        == f"/ip6/2402:d000:a500:2a86::1/tcp/4001/p2p/{sample_pid}"
    )
    assert (
        normalize_multiaddr(f"/dns/relay.example.com/tcp/4001/p2p/{sample_pid}", require_peer_id=True)
        == f"/dns/relay.example.com/tcp/4001/p2p/{sample_pid}"
    )
    for bad_ma, req_pid in (
        (f"/ip4/2402:d000:a500:2a86:d77c:ae3b:b3e2:1175/tcp/4001/p2p/{sample_pid}", True),
        (f"/ip6/[2402:d000::1]/tcp/4001/p2p/{sample_pid}", True),
        (f"/ip6/fe80::1%wlp4s0/tcp/4001/p2p/{sample_pid}", True),
        ("/ip6/::1/tcp/4001", True),
        ("127.0.0.1:4001", False),
    ):
        try:
            normalize_multiaddr(bad_ma, require_peer_id=req_pid)
            raise AssertionError(f"Expected ValueError for multiaddr={bad_ma!r}")
        except ValueError:
            pass

    # 3. Non-wildcard IPv4/IPv6 mismatch rejection
    for l_host, a_host in (
        ("127.0.0.1", "2402:d000:a500:2a86:d77c:ae3b:b3e2:1175"),
        ("::1", "192.168.1.10"),
    ):
        try:
            P2PNode(
                P2PNodeConfig(
                    role="passive",
                    listen_host=l_host,
                    listen_port=0,
                    advertise_host=a_host,
                    enable_dht=False,
                )
            )
            raise AssertionError(f"Expected ValueError for mismatch {l_host!r} -> {a_host!r}")
        except ValueError:
            pass

    # 4. Wildcard 0.0.0.0 -> :: upgrade with global IPv6 advertise_host (no /ip4/ emitted)
    gua = "2402:d000:a500:2a86:d77c:ae3b:b3e2:1175"
    gua_node = P2PNode(
        P2PNodeConfig(
            role="passive",
            listen_host="0.0.0.0",
            listen_port=0,
            advertise_host=gua,
            enable_dht=False,
        )
    )
    gua_node.start()
    try:
        assert gua_node.listen_addrs, "Expected advertised listen addrs for GUA node"
        addr = gua_node.listen_addrs[0]
        assert addr.startswith(f"/ip6/{gua}/tcp/"), f"Unexpected GUA addr: {addr}"
        assert addr.endswith(f"/p2p/{gua_node.peer_id}")
        assert "/ip4/" not in addr
        assert "/ip6/::/" not in addr
    finally:
        gua_node.stop()

    # 5. Live IPv6 TLS RPC + Identify peerstore check with 0.0.0.0 -> ::1 wildcard upgrade
    srv = P2PNode(
        P2PNodeConfig(
            role="passive",
            listen_host="0.0.0.0",
            listen_port=0,
            advertise_host="::1",
            enable_dht=False,
        )
    )
    srv.register_rpc_handler("ping", lambda raw: b"pong:" + raw)
    peer_v6 = P2PNode(
        P2PNodeConfig(
            role="passive",
            listen_host="::1",
            listen_port=0,
            enable_dht=False,
        )
    )
    client = P2PNode(
        P2PNodeConfig(
            role="active",
            listen_host=None,
            listen_port=-1,
            enable_dht=False,
        )
    )
    srv.start()
    peer_v6.start()
    client.start()
    try:
        assert srv.listen_addrs[0].startswith("/ip6/::1/tcp/"), srv.listen_addrs
        assert srv.listen_addrs[0].endswith(f"/p2p/{srv.peer_id}")

        resp_c = client.rpc_call(
            srv.peer_id,
            "ping",
            b"client",
            target_addrs=srv.listen_addrs,
            timeout=10.0,
        )
        assert resp_c == b"pong:client"

        resp_p = peer_v6.rpc_call(
            srv.peer_id,
            "ping",
            b"peer",
            target_addrs=srv.listen_addrs,
            timeout=10.0,
        )
        assert resp_p == b"pong:peer"

        time.sleep(0.2)
        peer_known = peer_v6.get_peer_addrs(srv.peer_id)
        assert any(a.startswith("/ip6/::1/tcp/") for a in peer_known), (
            f"Expected /ip6/::1/tcp/ in peerstore, got {peer_known}"
        )
        assert all("/ip6/::/" not in a and "/ip4/0.0.0.0/" not in a for a in peer_known), (
            f"Wildcard address leaked into peerstore: {peer_known}"
        )
    finally:
        client.stop()
        peer_v6.stop()
        srv.stop()

    alive_p2p = [
        t.name for t in threading.enumerate() if t.is_alive() and t.name.startswith("p2p-")
    ]
    assert not alive_p2p, f"Dangling p2p Trio threads after shutdown: {alive_p2p}"
    print("✓ test_ipv6_multiaddr_helpers_listen_advertise_and_identify passed")


def test_darwin_libssl_loader_prefers_cpython_and_avoids_bare_libssl() -> None:
    import ssl
    import types
    from unittest.mock import patch

    from libp2p.security.tls import openssl_verify
    import rs_p2p.p2p.node as node_mod

    def _fake_lib(banner: bytes, *, has_verify: bool = True) -> types.SimpleNamespace:
        ns = types.SimpleNamespace(OpenSSL_version=lambda _t: banner)
        if has_verify:
            ns.SSL_CTX_set_verify = object()
        return ns

    py_banner = "OpenSSL 3.5.9 29 Sep 2026"
    lib_exact = _fake_lib(py_banner.encode("utf-8"))
    lib_libressl = _fake_lib(b"LibreSSL 3.3.6")
    lib_homebrew = _fake_lib(b"OpenSSL 3.5.0 8 Apr 2025")
    fake_ssl_builtin = types.SimpleNamespace()
    fake_ssl_dyn = types.SimpleNamespace(__file__="/fake/_ssl.so")
    homebrew_path = "/opt/homebrew/opt/openssl@3/lib/libssl.3.dylib"

    # Case 1 (regression): CDLL(None) resolving to Apple LibreSSL 3.3.6 MUST be rejected
    calls_1: list[object] = []

    def _cdll_libressl(target: object) -> object:
        calls_1.append(target)
        if target is None:
            return lib_libressl
        raise OSError(f"unexpected load: {target!r}")

    with patch.dict(sys.modules, {"_ssl": fake_ssl_builtin}), patch.object(
        ssl, "OPENSSL_VERSION", py_banner
    ), patch.object(node_mod.ctypes, "CDLL", side_effect=_cdll_libressl), patch.object(
        node_mod.Path, "is_file", return_value=False
    ):
        try:
            node_mod._resolve_darwin_libssl()
            raise AssertionError("Expected RuntimeError rejecting LibreSSL CDLL(None)")
        except RuntimeError as exc:
            assert "python@3.12" in str(exc)
    assert calls_1 == [None], f"Expected only CDLL(None), got {calls_1}"
    assert "libssl.dylib" not in calls_1 and "ssl" not in calls_1

    # Case 2: exact-match CDLL(None) matching Python's OpenSSL_version(0) is accepted
    calls_2: list[object] = []

    def _cdll_exact(target: object) -> object:
        calls_2.append(target)
        if target is None:
            return lib_exact
        raise OSError(f"unexpected load: {target!r}")

    with patch.dict(sys.modules, {"_ssl": fake_ssl_builtin}), patch.object(
        ssl, "OPENSSL_VERSION", py_banner
    ), patch.object(node_mod.ctypes, "CDLL", side_effect=_cdll_exact):
        assert node_mod._resolve_darwin_libssl() is lib_exact
    assert calls_2 == [None], f"Expected only CDLL(None), got {calls_2}"

    # Case 3: dynamically linked _ssl.__file__ is preferred first without calling CDLL(None)
    calls_3: list[object] = []

    def _cdll_dyn(target: object) -> object:
        calls_3.append(target)
        if target == "/fake/_ssl.so":
            return lib_exact
        raise OSError(f"unexpected load: {target!r}")

    with patch.dict(sys.modules, {"_ssl": fake_ssl_dyn}), patch.object(
        ssl, "OPENSSL_VERSION", py_banner
    ), patch.object(node_mod.ctypes, "CDLL", side_effect=_cdll_dyn):
        assert node_mod._resolve_darwin_libssl() is lib_exact
    assert calls_3 == ["/fake/_ssl.so"], f"Expected only /fake/_ssl.so, got {calls_3}"

    # Case 4: Homebrew OpenSSL 3 fallback is selected when CDLL(None) is LibreSSL
    calls_4: list[object] = []

    def _cdll_homebrew(target: object) -> object:
        calls_4.append(target)
        if target is None:
            return lib_libressl
        if target == homebrew_path:
            return lib_homebrew
        raise OSError(f"unexpected load: {target!r}")

    def _is_file_homebrew(path_obj: node_mod.Path) -> bool:
        return str(path_obj) == homebrew_path

    with patch.dict(sys.modules, {"_ssl": fake_ssl_builtin}), patch.object(
        ssl, "OPENSSL_VERSION", py_banner
    ), patch.object(node_mod.ctypes, "CDLL", side_effect=_cdll_homebrew), patch.object(
        node_mod.Path, "is_file", autospec=True, side_effect=_is_file_homebrew
    ):
        assert node_mod._resolve_darwin_libssl() is lib_homebrew
    assert calls_4 == [None, homebrew_path], f"Unexpected calls: {calls_4}"
    assert "libssl.dylib" not in calls_4 and "ssl" not in calls_4

    # Case 5: _patch_darwin_libssl is a no-op on linux and idempotent on darwin
    orig_loader = openssl_verify._load_libssl
    had_flag = hasattr(openssl_verify, "_opengp_darwin_patched")
    orig_flag = getattr(openssl_verify, "_opengp_darwin_patched", False)
    try:
        if had_flag:
            delattr(openssl_verify, "_opengp_darwin_patched")
        with patch.object(node_mod.sys, "platform", "linux"):
            node_mod._patch_darwin_libssl()
        assert openssl_verify._load_libssl is orig_loader
        assert not getattr(openssl_verify, "_opengp_darwin_patched", False)

        with patch.object(node_mod.sys, "platform", "darwin"):
            node_mod._patch_darwin_libssl()
            assert openssl_verify._load_libssl is node_mod._resolve_darwin_libssl
            assert getattr(openssl_verify, "_opengp_darwin_patched", False) is True
            # Second call is idempotent
            sentinel_fn = lambda: None  # noqa: E731
            openssl_verify._load_libssl = sentinel_fn  # type: ignore[assignment]
            node_mod._patch_darwin_libssl()
            assert openssl_verify._load_libssl is sentinel_fn
    finally:
        openssl_verify._load_libssl = orig_loader
        if had_flag:
            openssl_verify._opengp_darwin_patched = orig_flag  # type: ignore[attr-defined]
        elif hasattr(openssl_verify, "_opengp_darwin_patched"):
            delattr(openssl_verify, "_opengp_darwin_patched")

    print("✓ test_darwin_libssl_loader_prefers_cpython_and_avoids_bare_libssl passed")


def test_ipv6_quic_listen_advertise_rpc_and_psk_guard() -> None:
    """Verify IPv6 QUIC listen/advertise rewrite, direct QUIC RPC, and PSK safety."""
    server = P2PNode(
        P2PNodeConfig(
            role="passive",
            listen_host="::",
            listen_port=0,
            advertise_host="::1",
            enable_dht=False,
            enable_quic=True,
            enable_dcutr=False,
            enable_autonat=False,
        )
    )
    server.register_rpc_handler("Ping", lambda raw: b"pong:" + raw)
    server.start()
    try:
        addrs = server.listen_addrs
        assert any("/ip6/::1/tcp/" in a for a in addrs), f"Missing IPv6 TCP addr: {addrs}"
        quic_addrs = [a for a in addrs if "/ip6/::1/udp/" in a and "/quic-v1/" in a]
        assert quic_addrs, f"Missing IPv6 QUIC addr: {addrs}"
        assert all("/ip6/::/" not in a for a in addrs), f"Wildcard :: leaked: {addrs}"
        assert server.bound_quic_port > 0

        client = P2PNode(
            P2PNodeConfig(
                role="active",
                listen_host=None,
                listen_port=-1,
                enable_dht=False,
                enable_quic=True,
                enable_relay_client=False,
                enable_dcutr=False,
                enable_autonat=False,
                enable_rpc_server=False,
            )
        )
        client.start()
        try:
            resp = client.rpc_call(
                server.peer_id,
                "Ping",
                b"ipv6-quic",
                target_addrs=[quic_addrs[0]],
                timeout=10.0,
            )
            assert resp == b"pong:ipv6-quic", f"Unexpected QUIC RPC response: {resp!r}"
        finally:
            client.stop()
    finally:
        server.stop()

    # PSK guard: QUIC must automatically disable when PSK is configured
    psk_node = P2PNode(
        P2PNodeConfig(
            role="passive",
            listen_host="::",
            listen_port=0,
            advertise_host="::1",
            psk="0" * 64,
            enable_dht=False,
            enable_quic=True,
            enable_dcutr=False,
            enable_autonat=False,
        )
    )
    psk_node.start()
    try:
        assert not psk_node._effective_enable_quic
        assert psk_node.bound_quic_port == 0
        assert all("/quic" not in a for a in psk_node.listen_addrs), psk_node.listen_addrs
    finally:
        psk_node.stop()

    print("✓ test_ipv6_quic_listen_advertise_rpc_and_psk_guard passed")


def main() -> None:
    test_ed25519_identity_persistence()
    test_tls_rpc_echo_8mib_and_error_handling()
    test_circuit_relay_v2_relayed_tls_2mib_payload()
    test_kad_dht_six_localhost_servers_and_client_mode_isolation()
    test_tls_rejects_tampered_peer_id()
    test_ipv6_multiaddr_helpers_listen_advertise_and_identify()
    test_darwin_libssl_loader_prefers_cpython_and_avoids_bare_libssl()
    test_ipv6_quic_listen_advertise_rpc_and_psk_guard()
    print("\nAll Phase 1 py-libp2p transport tests passed!")


if __name__ == "__main__":
    main()
