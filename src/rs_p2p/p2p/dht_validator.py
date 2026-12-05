"""Custom KadDHT record validator for /storage_index/ checkpoint manifests."""

from __future__ import annotations

import json
from typing import Any

from libp2p.records.pubkey import PublicKeyValidator
from libp2p.records.validator import NamespacedValidator, Validator


def _parse_manifest(value: bytes) -> dict[str, Any]:
    text = value.decode("utf-8")
    obj = json.loads(text)
    if not isinstance(obj, dict):
        raise ValueError("Manifest JSON must be an object")

    chk_id = obj.get("checkpoint_id")
    if not isinstance(chk_id, str) or not chk_id.strip():
        raise ValueError("Manifest missing non-empty string 'checkpoint_id'")

    for field in ("k", "m"):
        val = obj.get(field)
        if not isinstance(val, int) or isinstance(val, bool) or val < 1:
            raise ValueError(f"Manifest field '{field}' must be an integer >= 1")

    chunks = obj.get("chunks")
    if not isinstance(chunks, list):
        raise ValueError("Manifest field 'chunks' must be a list")

    return obj


class StorageManifestValidator(Validator):
    """Validates JSON checkpoint manifests and selects the freshest valid entry."""

    def validate(self, key: str, value: bytes) -> None:
        _parse_manifest(value)

    def select(self, key: str, values: list[bytes]) -> int:
        if not values:
            raise ValueError("Cannot select from empty value list")

        best_idx = 0
        best_rank = (-1, float("-inf"))
        for idx, raw in enumerate(values):
            try:
                obj = _parse_manifest(raw)
                ts_raw = obj.get("updated_at") or obj.get("created_at") or 0.0
                ts = float(ts_raw)
                rank = (1, ts)
            except Exception:
                rank = (-1, float("-inf"))

            if rank > best_rank:
                best_rank = rank
                best_idx = idx
        return best_idx


def build_dht_validator() -> NamespacedValidator:
    """Build strict NamespacedValidator supporting /pk/ and /storage_index/."""
    return NamespacedValidator(
        {
            "pk": PublicKeyValidator(),
            "storage_index": StorageManifestValidator(),
        },
        strict_validation=True,
    )
