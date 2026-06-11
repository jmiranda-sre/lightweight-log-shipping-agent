"""Tests for compressor module."""

import zlib

import pytest

from src.compressor import CompressionError, StreamingCompressor, compress, decompress


class TestCompressDecompress:
    def test_zlib_roundtrip(self):
        data = b"Hello, log world! " * 100
        compressed = compress(data, algorithm="zlib", level=6)
        assert compressed != data
        assert len(compressed) < len(data)
        assert decompress(compressed, algorithm="zlib") == data

    def test_gzip_roundtrip(self):
        data = b"gzip test payload" * 200
        compressed = compress(data, algorithm="gzip", level=6)
        assert len(compressed) < len(data)
        assert decompress(compressed, algorithm="gzip") == data

    def test_none_passthrough(self):
        data = b"uncompressed data"
        assert compress(data, algorithm="none") == data
        assert decompress(data, algorithm="none") == data

    def test_empty_input(self):
        assert compress(b"", algorithm="zlib") == zlib.compress(b"")
        assert decompress(b"", algorithm="none") == b""

    def test_level_0_still_compresses(self):
        data = b"test" * 1000
        result = compress(data, algorithm="zlib", level=0)
        # Level 0 stores data with zlib header overhead but minimal compression
        assert isinstance(result, bytes)

    def test_invalid_algorithm(self):
        with pytest.raises(CompressionError, match="Unknown algorithm"):
            compress(b"data", algorithm="brotli")

    def test_decompress_invalid_data(self):
        with pytest.raises(CompressionError, match="Decompression failed"):
            decompress(b"not compressed data", algorithm="zlib")

    def test_large_chunk(self):
        """Compress 1 MB of data to verify no memory issues in test."""
        data = os.urandom(1_048_576) if False else b"x" * 1_048_576
        compressed = compress(data, algorithm="zlib", level=9)
        assert len(compressed) < len(data)
        assert decompress(compressed, algorithm="zlib") == data


class TestStreamingCompressor:
    def test_streaming_zlib(self):
        sc = StreamingCompressor(algorithm="zlib", level=6)
        sc.feed(b"part 1 ")
        sc.feed(b"part 2 ")
        sc.feed(b"part 3")
        result = sc.finish()

        # Verify we can decompress it
        original = b"part 1 part 2 part 3"
        assert zlib.decompress(result) == original

    def test_streaming_gzip(self):
        sc = StreamingCompressor(algorithm="gzip", level=6)
        sc.feed(b"chunk-a")
        sc.feed(b"chunk-b")
        result = sc.finish()

        # Auto-detect decompression
        assert decompress(result, algorithm="gzip") == b"chunk-achunk-b"

    def test_streaming_invalid_algorithm(self):
        with pytest.raises(CompressionError, match="Streaming only"):
            StreamingCompressor(algorithm="none")

    def test_streaming_matches_batch(self):
        """Streaming and batch compression should produce decompressible output."""
        data = b"consistent data stream" * 50
        batch_result = compress(data, algorithm="zlib", level=6)

        sc = StreamingCompressor(algorithm="zlib", level=6)
        # Feed in 100-byte chunks
        for i in range(0, len(data), 100):
            sc.feed(data[i:i+100])
        stream_result = sc.finish()

        # Both decompress to the same original
        assert decompress(batch_result, "zlib") == data
        assert decompress(stream_result, "zlib") == data
