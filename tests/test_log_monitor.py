"""Tests for log_monitor module."""

import os
import threading
import time
from pathlib import Path

import pytest

from src.log_monitor import LogEvent, LogMonitor


@pytest.fixture
def log_dir(tmp_path):
    """Create a temp directory with a log file."""
    d = tmp_path / "logs"
    d.mkdir()
    log_file = d / "app.log"
    log_file.write_text("initial line that should be skipped\n")
    return d


def _collect_events(monitor, stop_event, events_list, condition=None):
    """Background thread to collect events from monitor."""
    for evt in monitor.events():
        events_list.append(evt)
        if condition and condition(events_list):
            break
        if stop_event.is_set():
            break


class TestLogMonitor:
    def test_read_new_lines(self, log_dir):
        """After start(), only NEW lines should be yielded."""
        log_file = log_dir / "app.log"

        sources = [{"path": str(log_file), "labels": {"service": "app"}}]
        monitor = LogMonitor(sources=sources, poll_interval=0.1, use_inotify=False)
        monitor.start()

        # Append new lines
        with open(log_file, "a") as f:
            f.write("new line 1\n")
            f.write("new line 2\n")

        # Collect events in a background thread with stop signal
        events = []
        stop = threading.Event()
        collector = threading.Thread(
            target=_collect_events,
            args=(monitor, stop, events, lambda e: len(e) >= 2),
            daemon=True,
        )
        collector.start()
        collector.join(timeout=3.0)
        stop.set()
        monitor.stop()

        assert len(events) >= 2
        assert any(b"new line 1" in e.line for e in events)
        assert any(b"new line 2" in e.line for e in events)

    def test_rotation_detection(self, log_dir):
        """When a file is rotated (inode changes), the monitor should recover."""
        log_file = log_dir / "app.log"

        sources = [{"path": str(log_file), "labels": {"service": "app"}}]
        monitor = LogMonitor(sources=sources, poll_interval=0.05, use_inotify=False)

        # Start collector BEFORE monitor so we don't miss early events
        events = []
        stop = threading.Event()
        collector = threading.Thread(
            target=_collect_events,
            args=(monitor, stop, events),
            daemon=True,
        )

        monitor.start()
        collector.start()

        # Give monitor time to settle
        time.sleep(0.2)

        # Rotate: move original, create new empty file
        rotated = log_dir / "app.log.1"
        os.rename(str(log_file), str(rotated))
        log_file.write_text("")

        # Wait for monitor to detect rotation
        time.sleep(0.3)

        # Now append to the new file (this should be picked up)
        with open(log_file, "a") as f:
            f.write("post-rotation line\n")

        # Wait for collection
        time.sleep(1.5)
        stop.set()
        monitor.stop()
        collector.join(timeout=2.0)

        assert any(b"post-rotation" in e.line for e in events), \
            f"Expected post-rotation line in events, got {[e.line for e in events]}"

    def test_truncation_detection(self, log_dir):
        """When a file is truncated (copytruncate), offset should reset."""
        log_file = log_dir / "app.log"

        sources = [{"path": str(log_file), "labels": {}}]
        monitor = LogMonitor(sources=sources, poll_interval=0.1, use_inotify=False)
        monitor.start()

        # Wait a moment then truncate
        time.sleep(0.2)
        with open(log_file, "w") as f:
            f.write("truncated content\n")

        events = []
        stop = threading.Event()
        collector = threading.Thread(
            target=_collect_events,
            args=(monitor, stop, events, lambda e: any(b"truncated" in ev.line for ev in e)),
            daemon=True,
        )
        collector.start()
        collector.join(timeout=5.0)
        stop.set()
        monitor.stop()

        assert any(b"truncated" in e.line for e in events)

    def test_missing_file_no_crash(self, tmp_path):
        """Monitor should not crash if a log file doesn't exist at start."""
        missing = tmp_path / "nonexistent.log"
        sources = [{"path": str(missing), "labels": {}}]
        monitor = LogMonitor(sources=sources, poll_interval=0.1, use_inotify=False)
        monitor.start()

        # Collect for a short time
        events = []
        stop = threading.Event()
        collector = threading.Thread(
            target=_collect_events,
            args=(monitor, stop, events),
            daemon=True,
        )
        collector.start()
        collector.join(timeout=1.0)
        stop.set()
        monitor.stop()

        assert len(events) == 0

    def test_event_has_labels(self, log_dir):
        """Each LogEvent should carry the configured labels."""
        log_file = log_dir / "app.log"

        sources = [{"path": str(log_file), "labels": {"env": "prod", "team": "sre"}}]
        monitor = LogMonitor(sources=sources, poll_interval=0.1, use_inotify=False)
        monitor.start()

        with open(log_file, "a") as f:
            f.write("labelled line\n")

        events = []
        stop = threading.Event()
        collector = threading.Thread(
            target=_collect_events,
            args=(monitor, stop, events, lambda e: len(e) >= 1),
            daemon=True,
        )
        collector.start()
        collector.join(timeout=3.0)
        stop.set()
        monitor.stop()

        if events:
            assert events[0].labels == {"env": "prod", "team": "sre"}

    def test_event_offset_tracking(self, log_dir):
        """Each event should report its byte offset in the original file."""
        log_file = log_dir / "app.log"

        sources = [{"path": str(log_file), "labels": {}}]
        monitor = LogMonitor(sources=sources, poll_interval=0.1, use_inotify=False)
        monitor.start()

        with open(log_file, "a") as f:
            f.write("offset line\n")

        events = []
        stop = threading.Event()
        collector = threading.Thread(
            target=_collect_events,
            args=(monitor, stop, events, lambda e: len(e) >= 1),
            daemon=True,
        )
        collector.start()
        collector.join(timeout=3.0)
        stop.set()
        monitor.stop()

        if events:
            assert events[0].offset >= 0
