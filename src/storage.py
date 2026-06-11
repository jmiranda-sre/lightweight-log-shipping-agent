"""Persistent local storage — SQLite-backed queue with backpressure.

Design goals:
  - Durability: every compressed chunk is written to SQLite **before** the
    caller acknowledges the data, so process crashes never lose data.
  - Bounded disk: ``max_disk_mb`` triggers backpressure; the agent either
    pauses ingestion or drops the oldest pending chunks.
  - Low RAM: only one row is materialised in Python at a time; payloads
    stay compressed inside SQLite pages.
"""

from __future__ import annotations

import hashlib
import os
import sqlite3
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Iterator, Optional

import structlog

logger = structlog.get_logger(__name__)


# ---------------------------------------------------------------------------
# Data types
# ---------------------------------------------------------------------------
@dataclass(frozen=True)
class Chunk:
    """A compressed log chunk ready for shipping."""

    id: str  # SHA-256 of (source + offset + timestamp)
    source_path: str
    offset: int  # byte offset in the original log file
    compressed_data: bytes
    algorithm: str  # "zlib" | "gzip" | "none"
    labels: str  # JSON-encoded labels
    created_at: float  # epoch seconds
    retry_count: int = 0


@dataclass(frozen=True)
class StorageStats:
    pending_count: int
    disk_bytes: int
    oldest_age_seconds: float


class StorageError(Exception):
    """Raised on storage-level failures."""


# ---------------------------------------------------------------------------
# SQLite schema
# ---------------------------------------------------------------------------
_SCHEMA = """
CREATE TABLE IF NOT EXISTS chunks (
    id              TEXT PRIMARY KEY,
    source_path     TEXT    NOT NULL,
    offset          INTEGER NOT NULL,
    compressed_data BLOB    NOT NULL,
    algorithm       TEXT    NOT NULL DEFAULT 'zlib',
    labels          TEXT    NOT NULL DEFAULT '{}',
    created_at      REAL    NOT NULL,
    retry_count     INTEGER NOT NULL DEFAULT 0,
    status          TEXT    NOT NULL DEFAULT 'pending'  -- pending | sending | done
);

CREATE INDEX IF NOT EXISTS idx_chunks_status_created
    ON chunks (status, created_at ASC);
"""


# ---------------------------------------------------------------------------
# Storage backend
# ---------------------------------------------------------------------------
class ChunkStorage:
    """SQLite-backed persistent queue for compressed log chunks."""

    def __init__(
        self,
        data_dir: str,
        max_disk_mb: int = 500,
        backpressure_strategy: str = "pause_ingest",
        retention_days: int = 7,
    ) -> None:
        self._data_dir = Path(data_dir)
        self._max_disk_bytes = max_disk_mb * 1024 * 1024
        self._bp_strategy = backpressure_strategy
        self._retention_seconds = retention_days * 86400
        self._db_path = self._data_dir / "queue.db"
        self._db: Optional[sqlite3.Connection] = None
        self._is_full = False

    # -- lifecycle -----------------------------------------------------------

    def open(self) -> None:
        """Open (or create) the SQLite database."""
        self._data_dir.mkdir(parents=True, exist_ok=True)
        self._db = sqlite3.connect(
            str(self._db_path),
            check_same_thread=False,
        )
        self._db.execute("PRAGMA journal_mode=WAL")
        self._db.execute("PRAGMA synchronous=NORMAL")
        self._db.execute("PRAGMA temp_store=MEMORY")
        self._db.executescript(_SCHEMA)
        self._db.commit()
        logger.info("storage.opened", db_path=str(self._db_path))

    def close(self) -> None:
        """Close the database connection."""
        if self._db:
            self._db.close()
            self._db = None
            logger.info("storage.closed")

    # -- write ---------------------------------------------------------------

    def enqueue(self, chunk: Chunk) -> bool:
        """Insert a chunk into the pending queue.

        Returns ``True`` on success, ``False`` when backpressure is
        applied (``pause_ingest`` strategy).
        """
        if self._db is None:
            raise StorageError("Storage not opened")

        if self._is_full and self._bp_strategy == "pause_ingest":
            logger.warn("storage.backpressure_active", strategy="pause_ingest")
            return False

        try:
            self._db.execute(
                """INSERT OR IGNORE INTO chunks
                   (id, source_path, offset, compressed_data, algorithm,
                    labels, created_at, retry_count, status)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'pending')""",
                (
                    chunk.id,
                    chunk.source_path,
                    chunk.offset,
                    chunk.compressed_data,
                    chunk.algorithm,
                    chunk.labels,
                    chunk.created_at,
                    chunk.retry_count,
                ),
            )
            self._db.commit()
        except sqlite3.Error as exc:
            logger.error("storage.enqueue_failed", error=str(exc))
            raise StorageError(f"enqueue failed: {exc}") from exc

        # Check disk usage after insert
        self._update_full_flag()
        if self._is_full and self._bp_strategy == "drop_oldest":
            self._drop_oldest_until_safe()
        return True

    # -- read ----------------------------------------------------------------

    def peek_pending(self, limit: int = 100) -> list[Chunk]:
        """Return up to *limit* pending chunks **without** removing them.

        Call :meth:`mark_sent` after successful delivery.
        """
        if self._db is None:
            raise StorageError("Storage not opened")

        rows = self._db.execute(
            """SELECT id, source_path, offset, compressed_data, algorithm,
                      labels, created_at, retry_count
               FROM chunks
               WHERE status = 'pending'
               ORDER BY created_at ASC
               LIMIT ?""",
            (limit,),
        ).fetchall()

        return [self._row_to_chunk(r) for r in rows]

    def mark_sending(self, chunk_ids: list[str]) -> None:
        """Mark chunks as ``sending`` so they won't be re-dispatched."""
        if self._db is None:
            raise StorageError("Storage not opened")
        self._db.executemany(
            "UPDATE chunks SET status = 'sending' WHERE id = ?",
            [(cid,) for cid in chunk_ids],
        )
        self._db.commit()

    def mark_sent(self, chunk_ids: list[str]) -> None:
        """Mark chunks as successfully shipped (will be cleaned up later)."""
        if self._db is None:
            raise StorageError("Storage not opened")
        self._db.executemany(
            "DELETE FROM chunks WHERE id = ? AND status = 'sending'",
            [(cid,) for cid in chunk_ids],
        )
        self._db.commit()
        logger.info("storage.chunks_sent", count=len(chunk_ids))
        self._update_full_flag()

    def mark_retry(self, chunk_ids: list[str]) -> None:
        """Move chunks back to ``pending`` and increment retry_count."""
        if self._db is None:
            raise StorageError("Storage not opened")
        self._db.executemany(
            """UPDATE chunks
               SET status = 'pending', retry_count = retry_count + 1
               WHERE id = ?""",
            [(cid,) for cid in chunk_ids],
        )
        self._db.commit()

    # -- maintenance ---------------------------------------------------------

    def cleanup(self) -> int:
        """Remove shipped chunks older than retention period.

        Returns the number of deleted rows.
        """
        if self._db is None:
            raise StorageError("Storage not opened")

        cutoff = time.time() - self._retention_seconds
        cursor = self._db.execute(
            "DELETE FROM chunks WHERE status = 'done' AND created_at < ?",
            (cutoff,),
        )
        self._db.commit()
        deleted = cursor.rowcount
        if deleted:
            logger.info("storage.cleanup", deleted_rows=deleted)
        return deleted

    def stats(self) -> StorageStats:
        """Return current queue statistics."""
        if self._db is None:
            raise StorageError("Storage not opened")

        row = self._db.execute(
            """SELECT COUNT(*),
                      COALESCE(SUM(LENGTH(compressed_data)), 0),
                      COALESCE(MIN(created_at), 0)
               FROM chunks
               WHERE status = 'pending'"""
        ).fetchone()

        count, disk_bytes, oldest_ts = row  # type: ignore[index]
        age = time.time() - oldest_ts if count > 0 else 0.0
        return StorageStats(
            pending_count=count,
            disk_bytes=disk_bytes,
            oldest_age_seconds=age,
        )

    @property
    def is_full(self) -> bool:
        return self._is_full

    # -- internals -----------------------------------------------------------

    @staticmethod
    def _row_to_chunk(row: tuple) -> Chunk:
        return Chunk(
            id=row[0],
            source_path=row[1],
            offset=row[2],
            compressed_data=row[3],
            algorithm=row[4],
            labels=row[5],
            created_at=row[6],
            retry_count=row[7],
        )

    def _update_full_flag(self) -> None:
        s = self.stats()
        self._is_full = s.disk_bytes >= self._max_disk_bytes

    def _drop_oldest_until_safe(self) -> None:
        if self._db is None:
            return
        while self._is_full:
            cursor = self._db.execute(
                """DELETE FROM chunks
                   WHERE id = (
                       SELECT id FROM chunks
                       WHERE status = 'pending'
                       ORDER BY created_at ASC
                       LIMIT 1
                   )"""
            )
            self._db.commit()
            if cursor.rowcount == 0:
                break
            self._update_full_flag()
            logger.warn("storage.dropped_oldest", remaining=self.stats().pending_count)
