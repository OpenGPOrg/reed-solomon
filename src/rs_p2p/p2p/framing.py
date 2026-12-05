"""Length-prefixed Protobuf RPC framing over py-libp2p streams."""

from __future__ import annotations

import struct
from typing import Any

from ..config import P2P_MAX_FRAME_BYTES
from ..proto import storage_pb2

WRITE_CHUNK_SIZE = 256 * 1024  # 256 KiB slices avoid muxer write stalls on large payloads
_HEADER_STRUCT = struct.Struct("!I")


class P2PRpcError(RuntimeError):
    """Error raised when a framed RPC fails locally or returns a remote error_code."""

    def __init__(self, error_code: str, message: str) -> None:
        self.error_code = error_code or "INTERNAL"
        self.message = message or self.error_code
        super().__init__(f"{self.error_code}: {self.message}")


async def read_exact(stream: Any, n: int) -> bytes:
    """Read exactly n bytes from a py-libp2p stream or raise EOFError."""
    if n < 0:
        raise ValueError(f"Cannot read negative byte count: {n}")
    if n == 0:
        return b""

    chunks = []
    remaining = n
    while remaining > 0:
        chunk = await stream.read(remaining)
        if not chunk:
            raise EOFError(f"Unexpected stream EOF with {remaining} of {n} bytes remaining")
        chunks.append(chunk)
        remaining -= len(chunk)
    return chunks[0] if len(chunks) == 1 else b"".join(chunks)


async def write_frame(
    stream: Any,
    frame: storage_pb2.RpcFrame,
    max_bytes: int = P2P_MAX_FRAME_BYTES,
) -> None:
    """Write a 4-byte length-prefixed RpcFrame in bounded chunks."""
    raw = frame.SerializeToString()
    if len(raw) > max_bytes:
        raise P2PRpcError(
            "FRAME_TOO_LARGE",
            f"Outbound RpcFrame size {len(raw)} exceeds limit {max_bytes}",
        )

    await stream.write(_HEADER_STRUCT.pack(len(raw)))
    view = memoryview(raw)
    for offset in range(0, len(raw), WRITE_CHUNK_SIZE):
        await stream.write(bytes(view[offset : offset + WRITE_CHUNK_SIZE]))


async def read_frame(
    stream: Any,
    max_bytes: int = P2P_MAX_FRAME_BYTES,
) -> storage_pb2.RpcFrame:
    """Read a 4-byte length-prefixed RpcFrame while enforcing max_bytes."""
    header = await read_exact(stream, _HEADER_STRUCT.size)
    (length,) = _HEADER_STRUCT.unpack(header)
    if length == 0:
        raise ValueError("Received zero-length RpcFrame")
    if length > max_bytes:
        raise P2PRpcError(
            "FRAME_TOO_LARGE",
            f"Inbound RpcFrame size {length} exceeds limit {max_bytes}",
        )
    body = await read_exact(stream, length)
    return storage_pb2.RpcFrame.FromString(body)
