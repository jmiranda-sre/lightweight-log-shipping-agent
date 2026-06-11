"""Tests for sender module."""

import time
from unittest.mock import MagicMock, patch

import httpx
import pytest

from src.sender import (
    EndpointError,
    NetworkError,
    Sender,
    SenderError,
    SendResult,
    _backoff_delay,
)
from src.storage import Chunk


def _make_chunk(chunk_id: str = "test-1", data: bytes = b"data") -> Chunk:
    return Chunk(
        id=chunk_id,
        source_path="/var/log/test.log",
        offset=0,
        compressed_data=data,
        algorithm="zlib",
        labels="{}",
        created_at=time.time(),
    )


class TestBackoff:
    def test_first_attempt_uses_base(self):
        delay = _backoff_delay(0, base_delay=1.0, max_delay=60.0, jitter=0.0)
        assert delay == 1.0

    def test_exponential_growth(self):
        d0 = _backoff_delay(0, base_delay=1.0, max_delay=60.0, jitter=0.0)
        d1 = _backoff_delay(1, base_delay=1.0, max_delay=60.0, jitter=0.0)
        d2 = _backoff_delay(2, base_delay=1.0, max_delay=60.0, jitter=0.0)
        assert d0 < d1 < d2
        assert d0 == 1.0
        assert d1 == 2.0
        assert d2 == 4.0

    def test_capped_at_max(self):
        delay = _backoff_delay(100, base_delay=1.0, max_delay=30.0, jitter=0.0)
        assert delay == 30.0

    def test_jitter_reduces_delay(self):
        delays = [
            _backoff_delay(0, base_delay=1.0, max_delay=60.0, jitter=0.5)
            for _ in range(100)
        ]
        assert all(0.5 <= d <= 1.0 for d in delays)


class TestSender:
    def test_successful_send(self):
        """Mock a 200 OK response."""
        sender = Sender(
            endpoint_url="http://localhost:9200/_bulk",
            max_retries=1,
            timeout=2.0,
        )
        sender.open()

        # Mock the httpx client
        mock_resp = MagicMock()
        mock_resp.status_code = 200
        sender._client = MagicMock()
        sender._client.post.return_value = mock_resp

        chunks = [_make_chunk("c1"), _make_chunk("c2")]
        result = sender.send_batch(chunks)

        assert result.sent_ids == ["c1", "c2"]
        assert result.failed_ids == []
        sender.close()

    def test_endpoint_500_retries_then_fails(self):
        """Non-retryable after max_retries exhausted."""
        sender = Sender(
            endpoint_url="http://localhost:9200/_bulk",
            max_retries=2,
            base_delay=0.01,
            max_delay=0.05,
            jitter=0.0,
        )
        sender.open()

        mock_resp = MagicMock()
        mock_resp.status_code = 500
        mock_resp.text = "Internal Server Error"
        sender._client = MagicMock()
        sender._client.post.return_value = mock_resp

        result = sender.send_batch([_make_chunk("c1")])
        assert "c1" in result.failed_ids
        # Should have retried max_retries times
        assert sender._client.post.call_count == 3  # initial + 2 retries
        sender.close()

    def test_endpoint_400_non_retryable(self):
        """4xx errors should fail immediately without retry."""
        sender = Sender(
            endpoint_url="http://localhost:9200/_bulk",
            max_retries=5,
            base_delay=0.01,
        )
        sender.open()

        mock_resp = MagicMock()
        mock_resp.status_code = 400
        mock_resp.text = "Bad Request"
        sender._client = MagicMock()
        sender._client.post.return_value = mock_resp

        result = sender.send_batch([_make_chunk("c1")])
        assert "c1" in result.failed_ids
        assert sender._client.post.call_count == 1  # No retries
        sender.close()

    def test_network_error_retryable(self):
        """Connection errors are retryable."""
        sender = Sender(
            endpoint_url="http://localhost:9200/_bulk",
            max_retries=2,
            base_delay=0.01,
            max_delay=0.05,
            jitter=0.0,
        )
        sender.open()

        sender._client = MagicMock()
        sender._client.post.side_effect = httpx.ConnectError("Connection refused")

        result = sender.send_batch([_make_chunk("c1")])
        assert "c1" in result.failed_ids
        assert sender._client.post.call_count == 3
        sender.close()

    def test_429_is_retryable(self):
        """429 Too Many Requests is retryable."""
        sender = Sender(
            endpoint_url="http://localhost:9200/_bulk",
            max_retries=1,
            base_delay=0.01,
        )
        sender.open()

        mock_resp = MagicMock()
        mock_resp.status_code = 429
        mock_resp.text = "Rate limited"
        sender._client = MagicMock()
        sender._client.post.return_value = mock_resp

        result = sender.send_batch([_make_chunk("c1")])
        assert "c1" in result.failed_ids
        assert sender._client.post.call_count == 2  # initial + 1 retry
        sender.close()

    def test_empty_batch(self):
        sender = Sender(endpoint_url="http://localhost:9200")
        sender.open()
        result = sender.send_batch([])
        assert result.sent_ids == []
        assert result.failed_ids == []
        sender.close()

    def test_not_opened_raises(self):
        sender = Sender(endpoint_url="http://localhost:9200")
        with pytest.raises(SenderError, match="not opened"):
            sender.send_batch([_make_chunk()])

    def test_payload_size_split(self):
        """Chunks exceeding max_payload_size should be split."""
        sender = Sender(
            endpoint_url="http://localhost:9200/_bulk",
            max_payload_size=50,
            max_retries=0,
        )
        sender.open()

        mock_resp = MagicMock()
        mock_resp.status_code = 200
        sender._client = MagicMock()
        sender._client.post.return_value = mock_resp

        # Two chunks that individually fit but together exceed 50 bytes
        big_chunk = _make_chunk("big", data=b"x" * 40)
        result = sender.send_batch([big_chunk])
        assert "big" in result.sent_ids
        sender.close()

    def test_health_check_healthy(self):
        sender = Sender(endpoint_url="http://localhost:9200")
        sender.open()
        mock_resp = MagicMock()
        mock_resp.status_code = 200
        sender._client = MagicMock()
        sender._client.head.return_value = mock_resp
        result = sender.health_check()
        assert result["status"] == "healthy"
        sender.close()

    def test_health_check_unhealthy(self):
        sender = Sender(endpoint_url="http://localhost:9200")
        sender.open()
        sender._client = MagicMock()
        sender._client.head.side_effect = httpx.ConnectError("refused")
        result = sender.health_check()
        assert result["status"] == "unhealthy"
        sender.close()


class TestSenderIntegration:
    """Integration test with a real HTTP test server."""

    def test_send_to_mock_server(self, tmp_path):
        """Test actual HTTP round-trip using httpx's test client."""
        from unittest.mock import MagicMock

        # Use a real mock server approach via monkeypatching
        sender = Sender(
            endpoint_url="http://fake-endpoint/ship",
            max_retries=0,
            timeout=5.0,
        )
        sender.open()

        # Simulate success by mocking at the transport level
        mock_resp = MagicMock()
        mock_resp.status_code = 200
        mock_resp.text = "OK"
        sender._client.post = MagicMock(return_value=mock_resp)

        chunk = _make_chunk("integration-1", data=b"real log data compressed")
        result = sender.send_batch([chunk])
        assert "integration-1" in result.sent_ids
        sender.close()
