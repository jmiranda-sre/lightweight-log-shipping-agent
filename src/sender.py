"""Sender module — resilient HTTP(S) POST with exponential-backoff retry.

Key design decisions:
  - **Timeout on every request** (default 10 s) — no unbounded hangs.
  - **Exponential backoff + jitter** — avoid thundering herd on shared
    endpoint.
  - **Batched send** — coalesce multiple chunks into one HTTP request up
    to ``max_payload_size``.
  - **Circuit-breaker-like** — after consecutive failures, increases the
    base delay to protect local CPU and network.
"""

from __future__ import annotations

import random
import time
from dataclasses import dataclass
from typing import Optional

import httpx
import structlog

from src.storage import Chunk

logger = structlog.get_logger(__name__)


# ---------------------------------------------------------------------------
# Error hierarchy
# ---------------------------------------------------------------------------
class SenderError(Exception):
    """Base class for sender errors."""

    retryable: bool = False


class NetworkError(SenderError):
    """Connection / timeout errors — always retryable."""

    retryable = True


class EndpointError(SenderError):
    """Non-2xx response from the endpoint."""

    def __init__(self, status_code: int, body: str = "") -> None:
        self.status_code = status_code
        self.body = body
        super().__init__(f"HTTP {status_code}: {body[:200]}")

    @property
    def retryable(self) -> bool:  # type: ignore[override]
        return self.status_code >= 500 or self.status_code == 429


# ---------------------------------------------------------------------------
# Backoff calculator
# ---------------------------------------------------------------------------
def _backoff_delay(
    attempt: int,
    base_delay: float = 1.0,
    max_delay: float = 60.0,
    jitter: float = 0.25,
) -> float:
    """Exponential backoff with full jitter.

    Formula: ``min(base * 2^attempt, max) * random(1-jitter, 1)``
    """
    delay = min(base_delay * (2 ** attempt), max_delay)
    jitter_factor = 1.0 - random.random() * jitter
    return delay * jitter_factor


# ---------------------------------------------------------------------------
# Sender
# ---------------------------------------------------------------------------
@dataclass
class SendResult:
    """Outcome of a send attempt for a batch of chunks."""

    sent_ids: list[str]
    failed_ids: list[str]
    error: Optional[SenderError] = None


class Sender:
    """HTTP(S) sender with retry, backoff, and batched payloads."""

    def __init__(
        self,
        endpoint_url: str,
        headers: Optional[dict[str, str]] = None,
        tls_verify: bool = True,
        timeout: float = 10.0,
        max_concurrent: int = 2,
        max_retries: int = 5,
        base_delay: float = 1.0,
        max_delay: float = 60.0,
        jitter: float = 0.25,
        max_payload_size: int = 1_048_576,
    ) -> None:
        self._endpoint = endpoint_url
        self._headers = headers or {"Content-Type": "application/octet-stream"}
        self._tls_verify = tls_verify
        self._timeout = timeout
        self._max_concurrent = max_concurrent
        self._max_retries = max_retries
        self._base_delay = base_delay
        self._max_delay = max_delay
        self._jitter = jitter
        self._max_payload_size = max_payload_size
        self._consecutive_failures = 0
        self._client: Optional[httpx.Client] = None

    # -- lifecycle -----------------------------------------------------------

    def open(self) -> None:
        """Create the reusable HTTP client."""
        self._client = httpx.Client(
            verify=self._tls_verify,
            timeout=httpx.Timeout(self._timeout, connect=5.0),
            limits=httpx.Limits(max_connections=self._max_concurrent),
            headers=self._headers,
        )
        logger.info("sender.opened", endpoint=self._endpoint)

    def close(self) -> None:
        if self._client:
            self._client.close()
            self._client = None
            logger.info("sender.closed")

    # -- public API ----------------------------------------------------------

    def send_batch(self, chunks: list[Chunk]) -> SendResult:
        """Send a batch of chunks in a single HTTP POST.

        Chunks that exceed ``max_retries`` are marked as permanently
        failed (caller should log/drop them).
        """
        if not chunks:
            return SendResult(sent_ids=[], failed_ids=[])

        if self._client is None:
            raise SenderError("Sender not opened — call open() first")

        # Group chunks into payloads respecting max_payload_size
        payloads = self._build_payloads(chunks)

        sent_ids: list[str] = []
        failed_ids: list[str] = []

        for payload_chunks, payload_data in payloads:
            attempt = 0
            while True:
                try:
                    resp = self._client.post(
                        self._endpoint,
                        content=payload_data,
                    )
                    if 200 <= resp.status_code < 300:
                        sent_ids.extend(c.id for c in payload_chunks)
                        self._consecutive_failures = 0
                        break

                    err = EndpointError(resp.status_code, resp.text)
                    if not err.retryable or attempt >= self._max_retries:
                        failed_ids.extend(c.id for c in payload_chunks)
                        logger.error(
                            "sender.endpoint_error",
                            status=resp.status_code,
                            attempt=attempt,
                            chunks=len(payload_chunks),
                        )
                        break

                except (httpx.ConnectError, httpx.TimeoutException) as exc:
                    err = NetworkError(str(exc))
                    if attempt >= self._max_retries:
                        failed_ids.extend(c.id for c in payload_chunks)
                        logger.error(
                            "sender.network_error",
                            error=str(exc),
                            attempt=attempt,
                            chunks=len(payload_chunks),
                        )
                        break

                except httpx.HTTPError as exc:
                    err = NetworkError(str(exc))
                    if attempt >= self._max_retries:
                        failed_ids.extend(c.id for c in payload_chunks)
                        break

                # Retry with backoff
                attempt += 1
                self._consecutive_failures += 1
                delay = _backoff_delay(
                    attempt,
                    base_delay=self._base_delay,
                    max_delay=self._max_delay,
                    jitter=self._jitter,
                )
                # Extra penalty for consecutive failures (circuit-breaker lite)
                if self._consecutive_failures > 3:
                    delay *= min(self._consecutive_failures, 10)

                logger.warn(
                    "sender.retry",
                    attempt=attempt,
                    delay=round(delay, 2),
                    consecutive_failures=self._consecutive_failures,
                )
                time.sleep(delay)

        return SendResult(
            sent_ids=sent_ids,
            failed_ids=failed_ids,
        )

    def health_check(self) -> dict[str, str]:
        """Lightweight connectivity check (HEAD or GET /)."""
        if self._client is None:
            return {"status": "unhealthy", "detail": "not initialised"}
        try:
            resp = self._client.head(self._endpoint, timeout=3.0)
            return {
                "status": "healthy" if resp.status_code < 500 else "degraded",
                "detail": f"HTTP {resp.status_code}",
            }
        except Exception as exc:
            return {"status": "unhealthy", "detail": str(exc)}

    # -- internals -----------------------------------------------------------

    def _build_payloads(
        self, chunks: list[Chunk]
    ) -> list[tuple[list[Chunk], bytes]]:
        """Split chunks into payloads that respect ``max_payload_size``.

        Each payload is the concatenation of the compressed data of its
        chunks. A lightweight 4-byte length header is prepended to each
        chunk so the receiver can split them back.
        """
        payloads: list[tuple[list[Chunk], bytes]] = []
        current_chunks: list[Chunk] = []
        current_size = 0

        for chunk in chunks:
            chunk_entry = (
                len(chunk.compressed_data).to_bytes(4, "big")
                + chunk.compressed_data
            )
            entry_size = len(chunk_entry)

            if current_size + entry_size > self._max_payload_size and current_chunks:
                payloads.append((current_chunks, self._assemble(current_chunks)))
                current_chunks = []
                current_size = 0

            current_chunks.append(chunk)
            current_size += entry_size

        if current_chunks:
            payloads.append((current_chunks, self._assemble(current_chunks)))

        return payloads

    @staticmethod
    def _assemble(chunks: list[Chunk]) -> bytes:
        """Build wire format: ``[4-byte len][data]`` per chunk."""
        parts: list[bytes] = []
        for c in chunks:
            data = c.compressed_data
            parts.append(len(data).to_bytes(4, "big") + data)
        return b"".join(parts)
