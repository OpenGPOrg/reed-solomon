"""Persistent Ed25519 identity keypair management for py-libp2p nodes."""

from __future__ import annotations

import os
from pathlib import Path
import tempfile
from typing import Optional

from libp2p.crypto.ed25519 import Ed25519PrivateKey, create_new_key_pair
from libp2p.crypto.keys import KeyPair

_ED25519_SEED_LEN = 32


def load_or_create_keypair(key_path: Optional[Path | str] = None) -> KeyPair:
    """Load a persisted 32-byte Ed25519 keypair or create and atomically save one."""
    if key_path is None:
        return create_new_key_pair()

    path = Path(key_path)
    if path.is_file():
        raw = path.read_bytes()
        if len(raw) != _ED25519_SEED_LEN:
            raise ValueError(
                f"Invalid Ed25519 key file '{path}': expected {_ED25519_SEED_LEN} bytes, got {len(raw)}"
            )
        priv = Ed25519PrivateKey.from_bytes(raw)
        return KeyPair(private_key=priv, public_key=priv.get_public_key())

    kp = create_new_key_pair()
    raw_seed = kp.private_key.to_bytes()
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path: Optional[Path] = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="wb",
            dir=path.parent,
            prefix=f".{path.stem}.",
            suffix=".tmp",
            delete=False,
        ) as tmp:
            tmp_path = Path(tmp.name)
            tmp.write(raw_seed)
            tmp.flush()
        os.chmod(tmp_path, 0o600)
        os.replace(tmp_path, path)
    except Exception:
        if tmp_path is not None and tmp_path.exists():
            try:
                tmp_path.unlink()
            except OSError:
                pass
        raise
    return kp
