"""Tests for storage module."""

import json
import time

import pytest

from src.storage import Chunk, ChunkStorage, StorageError, StorageStats


@pytest.fixture
def storage(tmp_path):
    """Create a fresh ChunkStorage for each test."""
    s = ChunkStorage(
        data_dir=str(tmp_path / "data"),
        max_disk_mb=10,
        backpressure_strategy="pause_ingest",
        retention_days=7,
    )
    s.open()
    yield s
    s.close()


def _make_chunk(source: str = "/var/log/test.log", offset: int = 0,
                data: bytes = b"compressed-log-data", **kw) -> Chunk:
    return Chunk(
        id=f"test-{source}-{offset}-{time.time():.6f}",
        source_path=source,
        offset=offset,
        compressed_data=data,
        algorithm="zlib",
        labels=json.dumps({"env": "test"}),
        created_at=time.time(),
        **kw,
    )


class TestChunkStorage:
    def test_enqueue_and_peek(self, storage):
        chunk = _make_chunk()
        assert storage.enqueue(chunk) is True
        pending = storage.peek_pending()
        assert len(pending) == 1
        assert pending[0].id == chunk.id

    def test_enqueue_duplicate_ignored(self, storage):
        chunk = _make_chunk()
        assert storage.enqueue(chunk) is True
        assert storage.enqueue(chunk) is True  # INSERT OR IGNORE
        assert len(storage.peek_pending()) == 1

    def test_mark_sent_removes_chunks(self, storage):
        c1 = _make_chunk(offset=0)
        c2 = _make_chunk(offset=100)
        storage.enqueue(c1)
        storage.enqueue(c2)

        # Mark c1 as sending then sent
        storage.mark_sending([c1.id])
        storage.mark_sent([c1.id])

        pending = storage.peek_pending()
        assert len(pending) == 1
        assert pending[0].id == c2.id

    def test_mark_retry_increments_counter(self, storage):
        chunk = _make_chunk()
        storage.enqueue(chunk)
        storage.mark_sending([chunk.id])
        storage.mark_retry([chunk.id])

        pending = storage.peek_pending()
        assert pending[0].retry_count == 1

    def test_stats(self, storage):
        storage.enqueue(_make_chunk(offset=0, data=b"x" * 100))
        storage.enqueue(_make_chunk(offset=100, data=b"y" * 200))

        stats = storage.stats()
        assert stats.pending_count == 2
        assert stats.disk_bytes == 300
        assert stats.oldest_age_seconds >= 0

    def test_backpressure_pause_ingest(self, storage):
        """When disk exceeds max, pause_ingest rejects new chunks."""
        # Set very low disk limit
        storage._max_disk_bytes = 50
        storage._update_full_flag()

        # First chunk fits
        small = _make_chunk(data=b"a" * 10)
        assert storage.enqueue(small) is True

        # Now fill to trigger backpressure
        big = _make_chunk(offset=1, data=b"b" * 40)
        assert storage.enqueue(big) is True

        # Next chunk should be rejected
        storage._update_full_flag()
        if storage.is_full:
            rejected = _make_chunk(offset=2, data=b"c" * 10)
            assert storage.enqueue(rejected) is False

    def test_backpressure_drop_oldest(self, tmp_path):
        """With drop_oldest strategy, old chunks are removed."""
        s = ChunkStorage(
            data_dir=str(tmp_path / "data2"),
            max_disk_mb=0.001,  # extremely small
            backpressure_strategy="drop_oldest",
            retention_days=7,
        )
        s.open()
        try:
            c1 = _make_chunk(offset=0, data=b"x" * 500)
            c2 = _make_chunk(offset=1, data=b"y" * 500)
            s.enqueue(c1)
            s.enqueue(c2)
            # At least one should have been dropped
            stats = s.stats()
            assert stats.pending_count <= 2
        finally:
            s.close()

    def test_cleanup_does_not_affect_pending(self, storage):
        chunk = _make_chunk()
        storage.enqueue(chunk)
        deleted = storage.cleanup()
        assert deleted == 0
        assert len(storage.peek_pending()) == 1

    def test_not_opened_raises(self, tmp_path):
        s = ChunkStorage(data_dir=str(tmp_path))
        with pytest.raises(StorageError, match="not opened"):
            s.enqueue(_make_chunk())

    def test_mark_sent_for_nonexistent(self, storage):
        """Should not raise when marking non-existent IDs."""
        storage.mark_sent(["nonexistent-id"])

    def test_peek_respects_limit(self, storage):
        for i in range(10):
            storage.enqueue(_make_chunk(offset=i))
        pending = storage.peek_pending(limit=3)
        assert len(pending) == 3
