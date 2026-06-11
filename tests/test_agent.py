"""Integration tests for the full agent pipeline.

These tests exercise the complete flow:
  monitor → compressor → storage → sender
without real network calls.
"""

import json
import os
import time
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from src.agent import LogShippingAgent, _chunk_id, _memory_rss_mb
from src.config import AppConfig, load_config_from_dict
from src.compressor import compress, decompress
from src.storage import Chunk, ChunkStorage
from src.sender import Sender


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
def _test_config(tmp_path, log_path: str) -> AppConfig:
    return load_config_from_dict({
        "agent": {
            "hostname": "test",
            "pid_file": str(tmp_path / "agent.pid"),
            "health_port": 0,
            "max_memory_mb": 50,
            "memory_check_interval": 999,
        },
        "logs": {
            "sources": [{"path": log_path, "labels": {"env": "test"}}],
            "read_chunk_size": 1024,
            "max_lines_per_chunk": 100,
            "flush_interval": 1,
        },
        "storage": {
            "data_dir": str(tmp_path / "data"),
            "max_disk_mb": 100,
            "backpressure_strategy": "pause_ingest",
            "retention_days": 1,
        },
        "sender": {
            "endpoint_url": "http://localhost:9999/ship",
            "timeout": 2.0,
            "max_retries": 0,
            "base_delay": 0.01,
            "max_delay": 0.05,
            "jitter": 0.0,
            "max_payload_size": 1_048_576,
        },
        "compressor": {"algorithm": "zlib", "level": 6},
        "logging": {"level": "debug", "output": "stderr", "structured": False},
    })


class TestChunkId:
    def test_deterministic(self):
        id1 = _chunk_id("/var/log/test.log", 0, 1.0)
        id2 = _chunk_id("/var/log/test.log", 0, 1.0)
        assert id1 == id2

    def test_different_inputs(self):
        id1 = _chunk_id("/var/log/a.log", 0, 1.0)
        id2 = _chunk_id("/var/log/b.log", 0, 1.0)
        assert id1 != id2


class TestMemoryRss:
    def test_returns_float(self):
        rss = _memory_rss_mb()
        assert isinstance(rss, float)
        assert rss >= 0


class TestFullPipeline:
    def test_compress_store_decompress(self, tmp_path):
        """End-to-end: compress → store → retrieve → decompress."""
        storage = ChunkStorage(
            data_dir=str(tmp_path / "data"),
            max_disk_mb=100,
        )
        storage.open()

        # Simulate log data
        raw = b"2026-06-11 INFO agent started\n" * 50
        compressed = compress(raw, algorithm="zlib", level=6)

        chunk = Chunk(
            id=_chunk_id("/var/log/app.log", 0, time.time()),
            source_path="/var/log/app.log",
            offset=0,
            compressed_data=compressed,
            algorithm="zlib",
            labels=json.dumps({"env": "test"}),
            created_at=time.time(),
        )

        storage.enqueue(chunk)
        pending = storage.peek_pending()
        assert len(pending) == 1

        # Decompress and verify
        retrieved = pending[0]
        recovered = decompress(retrieved.compressed_data, algorithm=retrieved.algorithm)
        assert recovered == raw

        storage.close()

    def test_network_failure_persists_data(self, tmp_path):
        """When sender fails, data remains in the queue."""
        storage = ChunkStorage(
            data_dir=str(tmp_path / "data"),
            max_disk_mb=100,
        )
        storage.open()

        raw = b"important log data\n" * 10
        compressed = compress(raw, algorithm="zlib", level=6)

        chunk_id = _chunk_id("/var/log/app.log", 0, time.time())
        chunk = Chunk(
            id=chunk_id,
            source_path="/var/log/app.log",
            offset=0,
            compressed_data=compressed,
            algorithm="zlib",
            labels="{}",
            created_at=time.time(),
        )
        storage.enqueue(chunk)

        # Simulate failed send
        chunks = storage.peek_pending()
        storage.mark_sending([c.id for c in chunks])

        # Network error → mark for retry
        storage.mark_retry([c.id for c in chunks])

        # Data should still be in queue
        pending = storage.peek_pending()
        assert len(pending) == 1
        assert pending[0].retry_count == 1

        # Data integrity: decompress still works
        recovered = decompress(pending[0].compressed_data, algorithm="zlib")
        assert recovered == raw

        storage.close()

    def test_backpressure_with_active_sender(self, tmp_path):
        """Backpressure should prevent new enqueues when disk is full."""
        storage = ChunkStorage(
            data_dir=str(tmp_path / "data"),
            max_disk_mb=1,  # very low limit
            backpressure_strategy="pause_ingest",
        )
        storage.open()

        # Enqueue a large chunk to fill the limit
        large_data = b"x" * (2 * 1024 * 1024)  # 2 MB, exceeds 1 MB limit
        chunk = Chunk(
            id="bp-test-1",
            source_path="/var/log/app.log",
            offset=0,
            compressed_data=large_data,
            algorithm="none",
            labels="{}",
            created_at=time.time(),
        )
        storage.enqueue(chunk)

        # Now the queue should be full
        storage._update_full_flag()
        assert storage.is_full

        # Next chunk should be rejected
        chunk2 = Chunk(
            id="bp-test-2",
            source_path="/var/log/app.log",
            offset=100,
            compressed_data=b"y" * 100,
            algorithm="none",
            labels="{}",
            created_at=time.time(),
        )
        result = storage.enqueue(chunk2)
        assert result is False

        storage.close()


class TestSenderWithStorage:
    def test_send_and_confirm(self, tmp_path):
        """Successful send should remove chunks from storage."""
        storage = ChunkStorage(
            data_dir=str(tmp_path / "data"),
            max_disk_mb=100,
        )
        storage.open()

        chunk = Chunk(
            id="send-test-1",
            source_path="/var/log/app.log",
            offset=0,
            compressed_data=b"compressed-payload",
            algorithm="zlib",
            labels="{}",
            created_at=time.time(),
        )
        storage.enqueue(chunk)

        # Mock sender
        sender = Sender(
            endpoint_url="http://fake/ship",
            max_retries=0,
        )
        sender.open()
        mock_resp = MagicMock()
        mock_resp.status_code = 200
        sender._client.post = MagicMock(return_value=mock_resp)

        # Drain
        pending = storage.peek_pending()
        storage.mark_sending([c.id for c in pending])
        result = sender.send_batch(pending)
        storage.mark_sent(result.sent_ids)

        # Queue should be empty
        assert len(storage.peek_pending()) == 0
        storage.close()
        sender.close()

    def test_send_failure_keeps_in_queue(self, tmp_path):
        """Failed send should keep chunks in queue for retry."""
        storage = ChunkStorage(
            data_dir=str(tmp_path / "data"),
            max_disk_mb=100,
        )
        storage.open()

        chunk = Chunk(
            id="fail-test-1",
            source_path="/var/log/app.log",
            offset=0,
            compressed_data=b"compressed-payload",
            algorithm="zlib",
            labels="{}",
            created_at=time.time(),
        )
        storage.enqueue(chunk)

        sender = Sender(
            endpoint_url="http://fake/ship",
            max_retries=0,
        )
        sender.open()
        mock_resp = MagicMock()
        mock_resp.status_code = 503
        mock_resp.text = "Service Unavailable"
        sender._client.post = MagicMock(return_value=mock_resp)

        pending = storage.peek_pending()
        storage.mark_sending([c.id for c in pending])
        result = sender.send_batch(pending)

        # Failed → mark retry
        if result.failed_ids:
            storage.mark_retry(result.failed_ids)

        # Data should still be available
        retry_pending = storage.peek_pending()
        assert len(retry_pending) == 1
        assert retry_pending[0].retry_count == 1

        storage.close()
        sender.close()


class TestCompressionRatio:
    def test_zlib_reduces_repetitive_logs(self):
        """Highly repetitive log data should compress well."""
        raw = b"2026-06-11 12:00:00 INFO Request processed status=200\n" * 1000
        compressed = compress(raw, algorithm="zlib", level=6)
        ratio = len(compressed) / len(raw)
        assert ratio < 0.1  # Should be <10% of original for repetitive data

    def test_gzip_similar_ratio(self):
        raw = b"repeated log line\n" * 500
        zlib_result = compress(raw, algorithm="zlib", level=6)
        gzip_result = compress(raw, algorithm="gzip", level=6)
        # gzip has slightly more header overhead but similar ratio
        assert abs(len(zlib_result) - len(gzip_result)) < 100

    def test_compression_saves_bandwidth(self, tmp_path):
        """Simulate a realistic log payload through the full store pipeline."""
        storage = ChunkStorage(
            data_dir=str(tmp_path / "data"),
            max_disk_mb=100,
        )
        storage.open()

        # Realistic syslog-like data
        raw_lines = [
            f"Jun 11 12:{m:02d}:00 hostname sshd[{1000+m}]: session opened for user admin\n".encode()
            for m in range(100)
        ]
        raw = b"".join(raw_lines)
        compressed = compress(raw, algorithm="zlib", level=6)

        # Verify significant savings
        assert len(compressed) < len(raw) * 0.5  # at least 50% reduction

        # Roundtrip through storage
        chunk = Chunk(
            id=_chunk_id("/var/log/auth.log", 0, time.time()),
            source_path="/var/log/auth.log",
            offset=0,
            compressed_data=compressed,
            algorithm="zlib",
            labels='{"service":"sshd"}',
            created_at=time.time(),
        )
        storage.enqueue(chunk)
        retrieved = storage.peek_pending()[0]
        recovered = decompress(retrieved.compressed_data, algorithm="zlib")
        assert recovered == raw

        storage.close()
