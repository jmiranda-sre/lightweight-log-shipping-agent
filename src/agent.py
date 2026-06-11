"""Main daemon orchestrator — ties together monitor, compressor, storage, sender.

Design constraints:
  - **< 20 MB RAM** — chunk-based processing, never hold an entire log
    file in memory.
  - **CPU-idle when no work** — event-driven via inotify/poll with sleep.
  - **Graceful degradation** — on network failure, data persists in the
    local SQLite queue and is shipped later.
  - **Self-monitoring** — periodic memory check; if the agent exceeds its
    budget it logs an alert and takes corrective action.
"""

from __future__ import annotations

import hashlib
import json
import os
import resource
import signal
import sys
import time
from pathlib import Path
from typing import Optional

import structlog

from src.config import AppConfig, load_config
from src.compressor import compress, CompressionError
from src.log_monitor import LogEvent, LogMonitor
from src.sender import Sender
from src.storage import Chunk, ChunkStorage

logger = structlog.get_logger(__name__)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
def _chunk_id(source_path: str, offset: int, timestamp: float) -> str:
    """Deterministic chunk ID for deduplication."""
    raw = f"{source_path}:{offset}:{timestamp:.6f}"
    return hashlib.sha256(raw.encode()).hexdigest()


def _memory_rss_mb() -> float:
    """Return current RSS in megabytes (Linux-only, falls back to 0)."""
    try:
        # ru_maxrss is in KB on Linux
        return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024
    except Exception:
        return 0.0


# ---------------------------------------------------------------------------
# Agent
# ---------------------------------------------------------------------------
class LogShippingAgent:
    """Main agent class — orchestrates the full pipeline."""

    def __init__(self, config: AppConfig) -> None:
        self._config = config
        self._running = False

        # Subsystems (initialised in start())
        self._monitor: Optional[LogMonitor] = None
        self._storage: Optional[ChunkStorage] = None
        self._sender: Optional[Sender] = None

        # Chunk accumulator
        self._buffer: list[bytes] = []
        self._buffer_source: str = ""
        self._buffer_offset: int = 0
        self._buffer_labels: dict[str, str] = {}
        self._buffer_line_count: int = 0
        self._buffer_byte_count: int = 0
        self._last_flush: float = 0.0

    # -- lifecycle -----------------------------------------------------------

    def start(self) -> None:
        """Initialise all subsystems and enter the main loop."""
        self._running = True
        cfg = self._config

        # Configure structlog
        structlog.configure(
            processors=[
                structlog.contextvars.merge_contextvars,
                structlog.processors.add_log_level,
                structlog.processors.TimeStamper(fmt="iso"),
                structlog.processors.StackInfoRenderer(),
                structlog.processors.format_exc_info,
                structlog.dev.ConsoleRenderer()
                if not cfg.logging.structured
                else structlog.processors.JSONRenderer(),
            ],
            wrapper_class=structlog.make_filtering_bound_logger(
                _log_level_int(cfg.logging.level)
            ),
        )

        logger.info(
            "agent.starting",
            hostname=cfg.agent.hostname,
            health_port=cfg.agent.health_port,
            max_memory_mb=cfg.agent.max_memory_mb,
        )

        # Storage
        self._storage = ChunkStorage(
            data_dir=cfg.storage.data_dir,
            max_disk_mb=cfg.storage.max_disk_mb,
            backpressure_strategy=cfg.storage.backpressure_strategy,
            retention_days=cfg.storage.retention_days,
        )
        self._storage.open()

        # Sender
        sc = cfg.sender
        self._sender = Sender(
            endpoint_url=sc.endpoint_url,
            headers=sc.headers,
            tls_verify=sc.tls_verify,
            timeout=sc.timeout,
            max_concurrent=sc.max_concurrent,
            max_retries=sc.retry.max_retries,
            base_delay=sc.retry.base_delay,
            max_delay=sc.retry.max_delay,
            jitter=sc.retry.jitter,
            max_payload_size=sc.max_payload_size,
        )
        self._sender.open()

        # Monitor
        sources = [
            {"path": s.path, "rotation_pattern": s.rotation_pattern, "labels": s.labels}
            for s in cfg.logs.sources
        ]
        self._monitor = LogMonitor(sources=sources)
        self._monitor.start()

        # Register signal handlers
        signal.signal(signal.SIGTERM, self._handle_signal)
        signal.signal(signal.SIGINT, self._handle_signal)

        self._last_flush = time.time()
        self._last_memory_check = time.time()
        self._last_cleanup = time.time()
        self._last_drain = time.time()

        logger.info("agent.started")
        self._main_loop()

    def stop(self) -> None:
        """Gracefully shut down all subsystems."""
        self._running = False
        logger.info("agent.stopping")

        # Flush pending buffer
        if self._buffer:
            self._flush_buffer()

        if self._monitor:
            self._monitor.stop()
        if self._sender:
            self._sender.close()
        if self._storage:
            self._storage.close()

        logger.info("agent.stopped")

    # -- main loop -----------------------------------------------------------

    def _main_loop(self) -> None:
        """Core event loop — ingest → compress → store → drain → send."""
        assert self._monitor is not None
        assert self._storage is not None
        assert self._sender is not None

        while self._running:
            # 1. Ingest: read new log events
            for event in self._monitor.events():
                if not self._running:
                    break
                self._ingest(event)

                # Periodic flush check inside the event loop
                now = time.time()
                if now - self._last_flush >= self._config.logs.flush_interval:
                    if self._buffer:
                        self._flush_buffer()

            # 2. Flush any remaining buffer
            if self._buffer:
                now = time.time()
                if now - self._last_flush >= self._config.logs.flush_interval:
                    self._flush_buffer()

            # 3. Drain: send pending chunks from storage
            now = time.time()
            if now - self._last_drain >= 1.0:
                self._drain_queue()
                self._last_drain = now

            # 4. Memory check
            if now - self._last_memory_check >= self._config.agent.memory_check_interval:
                self._check_memory()
                self._last_memory_check = now

            # 5. Cleanup old shipped data
            if now - self._last_cleanup >= 3600:  # hourly
                self._storage.cleanup()
                self._last_cleanup = now

    # -- ingest pipeline -----------------------------------------------------

    def _ingest(self, event: LogEvent) -> None:
        """Accumulate a log line into the current chunk buffer."""
        # If source changed, flush previous buffer first
        if self._buffer and event.source_path != self._buffer_source:
            self._flush_buffer()

        if not self._buffer:
            self._buffer_source = event.source_path
            self._buffer_offset = event.offset
            self._buffer_labels = event.labels

        self._buffer.append(event.line)
        self._buffer_line_count += 1
        self._buffer_byte_count += len(event.line)

        # Flush when chunk limits are reached
        if (
            self._buffer_byte_count >= self._config.logs.read_chunk_size
            or self._buffer_line_count >= self._config.logs.max_lines_per_chunk
        ):
            self._flush_buffer()

    def _flush_buffer(self) -> None:
        """Compress the current buffer and enqueue for shipping."""
        if not self._buffer:
            return

        assert self._storage is not None

        raw_data = b"".join(self._buffer)
        chunk_id = _chunk_id(self._buffer_source, self._buffer_offset, time.time())

        try:
            compressed = compress(
                raw_data,
                algorithm=self._config.compressor.algorithm,
                level=self._config.compressor.level,
            )
        except CompressionError as exc:
            logger.error("agent.compress_failed", error=str(exc), source=self._buffer_source)
            self._reset_buffer()
            return

        chunk = Chunk(
            id=chunk_id,
            source_path=self._buffer_source,
            offset=self._buffer_offset,
            compressed_data=compressed,
            algorithm=self._config.compressor.algorithm,
            labels=json.dumps(self._buffer_labels),
            created_at=time.time(),
        )

        accepted = self._storage.enqueue(chunk)
        if not accepted:
            logger.warn("agent.chunk_rejected_backpressure", source=self._buffer_source)
        else:
            logger.debug(
                "agent.chunk_enqueued",
                chunk_id=chunk_id[:12],
                raw_bytes=len(raw_data),
                compressed_bytes=len(compressed),
                ratio=round(len(compressed) / max(len(raw_data), 1), 2),
            )

        self._reset_buffer()

    def _reset_buffer(self) -> None:
        self._buffer = []
        self._buffer_source = ""
        self._buffer_offset = 0
        self._buffer_labels = {}
        self._buffer_line_count = 0
        self._buffer_byte_count = 0
        self._last_flush = time.time()

    # -- drain pipeline ------------------------------------------------------

    def _drain_queue(self) -> None:
        """Pull pending chunks from storage and send them."""
        assert self._storage is not None
        assert self._sender is not None

        chunks = self._storage.peek_pending(limit=50)
        if not chunks:
            return

        chunk_ids = [c.id for c in chunks]
        self._storage.mark_sending(chunk_ids)

        result = self._sender.send_batch(chunks)

        if result.sent_ids:
            self._storage.mark_sent(result.sent_ids)

        if result.failed_ids:
            self._storage.mark_retry(result.failed_ids)
            logger.warn(
                "agent.drain_partial_failure",
                sent=len(result.sent_ids),
                failed=len(result.failed_ids),
            )

    # -- self-monitoring -----------------------------------------------------

    def _check_memory(self) -> None:
        rss = _memory_rss_mb()
        limit = self._config.agent.max_memory_mb

        if rss > limit:
            logger.error(
                "agent.memory_exceeded",
                rss_mb=round(rss, 1),
                limit_mb=limit,
                action="flushing_buffers_and_warning",
            )
            # Emergency: flush anything in the buffer to reduce memory
            if self._buffer:
                self._flush_buffer()

        elif rss > limit * 0.8:
            logger.warn(
                "agent.memory_high",
                rss_mb=round(rss, 1),
                limit_mb=limit,
                pct=round(rss / limit * 100, 1),
            )

    # -- signals -------------------------------------------------------------

    def _handle_signal(self, signum: int, frame) -> None:
        logger.info("agent.signal_received", signal=signum)
        self._running = False


# ---------------------------------------------------------------------------
# Health server (lightweight HTTP on health_port)
# ---------------------------------------------------------------------------
class HealthServer:
    """Minimal HTTP health server using only stdlib — no framework overhead.

    Responds to ``GET /health`` with JSON status.
    """

    def __init__(self, agent: LogShippingAgent, config: AppConfig) -> None:
        self._agent = agent
        self._config = config
        self._port = config.agent.health_port
        self._started_at = time.time()
        self._server = None

    def start(self) -> None:
        if self._port <= 0:
            return
        from http.server import HTTPServer, BaseHTTPRequestHandler
        import threading

        agent_ref = self._agent
        config_ref = self._config
        started_at = self._started_at

        class _Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                if self.path != "/health":
                    self.send_response(404)
                    self.end_headers()
                    return

                rss = _memory_rss_mb()
                payload = {
                    "status": "healthy" if rss <= config_ref.agent.max_memory_mb else "unhealthy",
                    "timestamp": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                    "version": "1.0.0",
                    "uptime_seconds": int(time.time() - started_at),
                    "memory_rss_mb": round(rss, 1),
                    "memory_limit_mb": config_ref.agent.max_memory_mb,
                }

                body = json.dumps(payload).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, fmt, *args):
                pass  # Silence default stderr logging

        try:
            self._server = HTTPServer(("0.0.0.0", self._port), _Handler)
            t = threading.Thread(target=self._server.serve_forever, daemon=True)
            t.start()
            logger.info("agent.health_server_started", port=self._port)
        except OSError as exc:
            logger.warn("agent.health_server_failed", port=self._port, error=str(exc))

    def stop(self) -> None:
        if self._server:
            self._server.shutdown()
            self._server = None


# ---------------------------------------------------------------------------
# Daemon helpers
# ---------------------------------------------------------------------------
def _daemonize(pid_file: str) -> None:
    """Double-fork to detach from terminal (classic Unix daemon)."""
    pid = os.fork()
    if pid > 0:
        sys.exit(0)

    os.setsid()

    pid = os.fork()
    if pid > 0:
        sys.exit(0)

    # Redirect standard FDs to /dev/null
    devnull = os.open(os.devnull, os.O_RDWR)
    os.dup2(devnull, 0)
    os.dup2(devnull, 1)
    os.dup2(devnull, 2)
    os.close(devnull)

    # Write PID file
    Path(pid_file).parent.mkdir(parents=True, exist_ok=True)
    Path(pid_file).write_text(str(os.getpid()))


def _log_level_int(level: str) -> int:
    """Map string level to structlog int."""
    mapping = {"debug": 10, "info": 20, "warn": 30, "error": 40}
    return mapping.get(level, 20)


# ---------------------------------------------------------------------------
# CLI entry point
# ---------------------------------------------------------------------------
def main() -> None:
    """Entry point — parse args, load config, start agent."""
    import argparse

    parser = argparse.ArgumentParser(description="Log Shipping Agent")
    parser.add_argument(
        "-c", "--config",
        default="/etc/log-shipping-agent/config.yaml",
        help="Path to config.yaml",
    )
    parser.add_argument(
        "-d", "--daemon",
        action="store_true",
        help="Run as background daemon (double-fork)",
    )
    parser.add_argument(
        "--once",
        action="store_true",
        help="Process pending queue once and exit (maintenance mode)",
    )
    args = parser.parse_args()

    cfg = load_config(args.config)

    if args.daemon:
        _daemonize(cfg.agent.pid_file)

    agent = LogShippingAgent(cfg)
    health = HealthServer(agent, cfg)

    try:
        health.start()
        if args.once:
            # Maintenance: just drain the queue and exit
            agent._storage = ChunkStorage(
                data_dir=cfg.storage.data_dir,
                max_disk_mb=cfg.storage.max_disk_mb,
                backpressure_strategy=cfg.storage.backpressure_strategy,
                retention_days=cfg.storage.retention_days,
            )
            agent._storage.open()
            agent._sender = Sender(
                endpoint_url=cfg.sender.endpoint_url,
                headers=cfg.sender.headers,
                tls_verify=cfg.sender.tls_verify,
                timeout=cfg.sender.timeout,
                max_concurrent=cfg.sender.max_concurrent,
                max_retries=cfg.sender.retry.max_retries,
                base_delay=cfg.sender.retry.base_delay,
                max_delay=cfg.sender.retry.max_delay,
                jitter=cfg.sender.retry.jitter,
                max_payload_size=cfg.sender.max_payload_size,
            )
            agent._sender.open()
            agent._drain_queue()
            agent._storage.close()
            agent._sender.close()
        else:
            agent.start()
    except KeyboardInterrupt:
        pass
    finally:
        agent.stop()
        health.stop()

        # Clean PID file
        try:
            Path(cfg.agent.pid_file).unlink(missing_ok=True)
        except OSError:
            pass


if __name__ == "__main__":
    main()
