"""Configuration constants for Reed-Solomon P2P Storage & KadDHT."""

from pathlib import Path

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
