"""Configuration constants for Reed-Solomon P2P Storage & KadDHT."""

import os
from pathlib import Path


def _env_float(name: str, default: float) -> float:
    """Read a positive float timeout override from an environment variable."""
    raw = os.environ.get(name, "").strip()
    if not raw:
        return default
    val = float(raw)
    if val <= 0:
        raise ValueError(f"Environment variable {name} must be > 0, got {raw!r}")
    return val

# Reed-Solomon Defaults
DEFAULT_K = 4  # Number of data chunks
DEFAULT_M = 2  # Number of parity chunks (fault tolerance up to m failed nodes)

# KadDHT Defaults
DHT_REFRESH_INTERVAL_SEC = 60.0
DHT_REPUBLISH_INTERVAL_SEC = 300.0

# Namespaces
NS_STORAGE_INDEX = "storage_index"  # Chunk location index & checkpoint manifests

# Paths
BASE_DIR = Path(__file__).resolve().parent.parent.parent
VOLUNTEER_STORAGE_DIR = BASE_DIR / "volunteer_storage"

# py-libp2p Transport & NAT Defaults (Phase 1+)
P2P_STORAGE_PROTOCOL = "/opengp/storage/1.0.0"
P2P_DHT_PROTOCOL_PREFIX = "/opengp"
P2P_MAX_FRAME_BYTES = 64 * 1024 * 1024  # 64 MiB

DEFAULT_P2P_PORT = 4001
DEFAULT_RELAY_PORT = 4001

DEFAULT_RELAY_MAX_CIRCUIT_BYTES = 4 * 1024 * 1024 * 1024  # 4 GiB
DEFAULT_RELAY_MAX_DURATION_SEC = 3600
DEFAULT_RELAY_MAX_RESERVATIONS = 128
DEFAULT_RELAY_MAX_CIRCUIT_CONNS = 256
DEFAULT_RELAY_RESERVATION_TTL_SEC = 3600

# 0 disables KadDHT per-bucket subnet cap (MAX_PEERS_PER_SUBNET=2) for localhost/LAN tests
DEFAULT_DHT_MAX_PEERS_PER_SUBNET = 0

# Configurable WAN-friendly timeout defaults (seconds), overridable via RS_P2P_* env vars,
# SDK constructor/method kwargs, or CLI --timeout flags.
DEFAULT_STARTUP_TIMEOUT_SEC = _env_float("RS_P2P_STARTUP_TIMEOUT_SEC", 30.0)
DEFAULT_CONNECT_TIMEOUT_SEC = _env_float("RS_P2P_CONNECT_TIMEOUT_SEC", 15.0)
DEFAULT_DHT_TIMEOUT_SEC = _env_float("RS_P2P_DHT_TIMEOUT_SEC", 20.0)
DEFAULT_STORE_CHUNK_TIMEOUT_SEC = _env_float("RS_P2P_STORE_CHUNK_TIMEOUT_SEC", 30.0)
DEFAULT_STORE_CHECKPOINT_TIMEOUT_SEC = _env_float("RS_P2P_STORE_CHECKPOINT_TIMEOUT_SEC", 90.0)
DEFAULT_GET_CHUNK_TIMEOUT_SEC = _env_float("RS_P2P_GET_CHUNK_TIMEOUT_SEC", 25.0)
DEFAULT_RESTORE_TIMEOUT_SEC = _env_float("RS_P2P_RESTORE_TIMEOUT_SEC", 45.0)
DEFAULT_DELETE_CHUNK_TIMEOUT_SEC = _env_float("RS_P2P_DELETE_CHUNK_TIMEOUT_SEC", 10.0)

# Opt-in QUIC/UDP transport alongside TCP for IPv4/IPv6 DCUtR UDP hole punching
DEFAULT_ENABLE_QUIC = os.environ.get("RS_P2P_ENABLE_QUIC", "").strip().lower() in (
    "1",
    "true",
    "yes",
    "on",
)
