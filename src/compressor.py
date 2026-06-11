"""Compression module — chunked zlib/gzip with bounded memory usage.

All public functions accept and return ``bytes`` only. The caller is
responsible for chunking; this module never holds more than one chunk
in memory at a time.
"""

from __future__ import annotations

import zlib
from typing import Optional


class CompressionError(Exception):
    """Raised when compression or decompression fails."""


def compress(
    data: bytes,
    algorithm: str = "zlib",
    level: int = 6,
) -> bytes:
    """Compress *data* using the specified algorithm.

    Args:
        data: Raw bytes to compress.
        algorithm: ``"zlib"`` | ``"gzip"`` | ``"none"``.
        level: Compression level 0–9.

    Returns:
        Compressed bytes (or *data* unchanged when algorithm is ``"none"``).

    Raises:
        CompressionError: On invalid algorithm or zlib failure.
    """
    if algorithm == "none":
        return data
    if algorithm == "zlib":
        try:
            return zlib.compress(data, level)
        except zlib.error as exc:
            raise CompressionError(f"zlib compress failed: {exc}") from exc
    if algorithm == "gzip":
        try:
            # gzip is zlib with wbits=31 (gzip header)
            return zlib.compress(data, level, wbits=zlib.MAX_WBITS | 16)
        except zlib.error as exc:
            raise CompressionError(f"gzip compress failed: {exc}") from exc
    raise CompressionError(f"Unknown algorithm: '{algorithm}'")


def decompress(
    data: bytes,
    algorithm: str = "zlib",
) -> bytes:
    """Decompress *data* previously compressed with :func:`compress`.

    Uses ``wbits=47`` (auto-detect zlib/gzip header) so callers don't
    need to remember which variant was used.

    Raises:
        CompressionError: On decompression failure.
    """
    if algorithm == "none":
        return data
    if algorithm in ("zlib", "gzip"):
        try:
            # wbits=47 → MAX_WBITS|32 → auto-detect zlib vs gzip
            return zlib.decompress(data, wbits=zlib.MAX_WBITS | 32)
        except zlib.error as exc:
            raise CompressionError(f"Decompression failed: {exc}") from exc
    raise CompressionError(f"Unknown algorithm: '{algorithm}'")


class StreamingCompressor:
    """Incremental compressor that bounds memory by flushing on demand.

    Use for very large inputs where loading the entire payload into a
    single ``compress()`` call would exceed the memory budget.

    Usage::

        sc = StreamingCompressor(algorithm="zlib", level=6)
        sc.feed(chunk1)
        sc.feed(chunk2)
        result = sc.finish()
    """

    def __init__(self, algorithm: str = "zlib", level: int = 6) -> None:
        if algorithm not in ("zlib", "gzip"):
            raise CompressionError(f"Streaming only supports zlib/gzip, got '{algorithm}'")
        self._algorithm = algorithm
        wbits = zlib.MAX_WBITS
        if algorithm == "gzip":
            wbits = zlib.MAX_WBITS | 16
        self._obj = zlib.compressobj(level, zlib.DEFLATED, wbits)
        self._parts: list[bytes] = []

    def feed(self, data: bytes) -> None:
        """Add data to the compression pipeline."""
        self._parts.append(self._obj.compress(data))

    def finish(self) -> bytes:
        """Flush and return the complete compressed payload."""
        self._parts.append(self._obj.flush(zlib.Z_FINISH))
        result = b"".join(self._parts)
        self._parts.clear()
        return result
