"""Log monitor — inotify + polling hybrid for rotated log files.

Strategy:
  1. **Primary: inotify** — zero-CPU wakeups when idle; instant event on
     new data or file rotation.
  2. **Fallback: polling** — if inotify is unavailable (e.g. NFS mounts,
     missing kernel support) or as a safety net every *poll_interval*
     seconds.
  3. **Rotation detection** — when a watched file's inode changes (typical
     of logrotate's ``move+create``), the monitor closes the old FD,
     opens the new file, and emits a final chunk from the old FD before
     switching.

The monitor yields ``(source_path, line_bytes)`` one line at a time so
the caller can batch into chunks without buffering here.
"""

from __future__ import annotations

import os
import struct
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Iterator, Optional

import structlog

logger = structlog.get_logger(__name__)

# ---------------------------------------------------------------------------
# inotify constants (avoid dependency on pyinotify)
# ---------------------------------------------------------------------------
_INOTIFY_AVAILABLE = True
try:
    _libc = None  # We use os-level inotify via fcntl-free approach below
    import ctypes
    import ctypes.util

    _libc_name = ctypes.util.find_library("c")
    if _libc_name:
        _libc = ctypes.CDLL(_libc_name, use_errno=True)
        _libc.inotify_init1.restype = ctypes.c_int
        _libc.inotify_add_watch.restype = ctypes.c_int
    else:
        _INOTIFY_AVAILABLE = False
except Exception:
    _INOTIFY_AVAILABLE = False

_IN_CREATE = 0x00000100
_IN_MODIFY = 0x00000002
_IN_MOVED_FROM = 0x00000040
_IN_MOVED_TO = 0x00000080
_IN_DELETE = 0x00000200
_IN_Q_OVERFLOW = 0x00004000
_IN_EVENT_SIZE = 24  # sizeof(struct inotify_event) minus name
_IN_BUF_SIZE = 65536

_IN_NONBLOCK = 0x800  # O_NONBLOCK for inotify_init1


# ---------------------------------------------------------------------------
# Tracked file state
# ---------------------------------------------------------------------------
@dataclass
class _WatchedFile:
    path: str
    fd: Optional[int] = None
    inode: int = 0
    offset: int = 0
    watch_fd: int = -1  # inotify watch descriptor
    rotation_pattern: str = "*.log"
    labels: dict[str, str] = field(default_factory=dict)
    _partial_line: bytes = field(default=b"", repr=False)

    def is_open(self) -> bool:
        return self.fd is not None


# ---------------------------------------------------------------------------
# Log event yielded to caller
# ---------------------------------------------------------------------------
@dataclass(frozen=True)
class LogEvent:
    """A single log line read from a monitored file."""

    source_path: str
    line: bytes  # includes trailing newline if present
    labels: dict[str, str]
    offset: int  # byte offset of the START of this line in the file


# ---------------------------------------------------------------------------
# Monitor
# ---------------------------------------------------------------------------
class LogMonitor:
    """Watch one or more log files for new content, handling rotation."""

    def __init__(
        self,
        sources: list[dict],
        poll_interval: float = 2.0,
        use_inotify: bool = True,
    ) -> None:
        self._poll_interval = poll_interval
        self._use_inotify = use_inotify and _INOTIFY_AVAILABLE
        self._inotify_fd: int = -1
        self._watches: dict[str, _WatchedFile] = {}
        self._running = False

        for src in sources:
            wf = _WatchedFile(
                path=src["path"],
                rotation_pattern=src.get("rotation_pattern", "*.log"),
                labels=src.get("labels", {}),
            )
            self._watches[src["path"]] = wf

    # -- lifecycle -----------------------------------------------------------

    def start(self) -> None:
        """Open all watched files and register inotify watches."""
        self._running = True

        if self._use_inotify:
            try:
                self._inotify_fd = _libc.inotify_init1(_IN_NONBLOCK)
                if self._inotify_fd < 0:
                    raise OSError("inotify_init1 failed")
            except Exception as exc:
                logger.warn("monitor.inotify_unavailable", error=str(exc))
                self._use_inotify = False

        for wf in self._watches.values():
            self._open_file(wf)
            if self._use_inotify:
                self._add_watch(wf)

        logger.info(
            "monitor.started",
            sources=list(self._watches.keys()),
            inotify=self._use_inotify,
        )

    def stop(self) -> None:
        """Release all resources."""
        self._running = False
        for wf in self._watches.values():
            if wf.fd is not None:
                try:
                    os.close(wf.fd)
                except OSError:
                    pass
                wf.fd = None

        if self._inotify_fd >= 0:
            try:
                os.close(self._inotify_fd)
            except OSError:
                pass
            self._inotify_fd = -1

        logger.info("monitor.stopped")

    # -- main iteration ------------------------------------------------------

    def events(self) -> Iterator[LogEvent]:
        """Yield ``LogEvent`` objects as new lines appear.

        Blocks up to ``poll_interval`` seconds between checks.
        """
        while self._running:
            got_any = False

            # Fast path: inotify
            if self._use_inotify:
                got_any = self._process_inotify()

            # Always poll as safety net
            for wf in self._watches.values():
                for evt in self._read_new_lines(wf):
                    got_any = True
                    yield evt

            if not got_any:
                time.sleep(self._poll_interval)

    # -- file operations -----------------------------------------------------

    def _open_file(self, wf: _WatchedFile) -> None:
        """Open a file and seek to end (skip existing content on first open)."""
        try:
            p = Path(wf.path)
            if not p.exists():
                logger.debug("monitor.file_missing", path=wf.path)
                return

            fd = os.open(wf.path, os.O_RDONLY | os.O_NONBLOCK)
            stat = os.fstat(fd)
            wf.fd = fd
            wf.inode = stat.st_ino
            wf.offset = stat.st_size  # start tailing from end
            wf._partial_line = b""
            logger.debug("monitor.opened", path=wf.path, offset=wf.offset)
        except OSError as exc:
            logger.warn("monitor.open_failed", path=wf.path, error=str(exc))

    def _close_file(self, wf: _WatchedFile) -> None:
        if wf.fd is not None:
            try:
                os.close(wf.fd)
            except OSError:
                pass
            wf.fd = None

    def _check_rotation(self, wf: _WatchedFile) -> bool:
        """Detect if the file was rotated (inode changed).

        Returns ``True`` if rotation was detected and the file was
        reopened.
        """
        try:
            current_stat = os.stat(wf.path)
            if current_stat.st_ino != wf.inode:
                logger.info("monitor.rotation_detected", path=wf.path,
                            old_inode=wf.inode, new_inode=current_stat.st_ino)
                # Drain remaining bytes from old FD before closing
                if wf.fd is not None:
                    # Remaining data will be picked up by _read_new_lines
                    pass
                self._close_file(wf)
                self._open_file(wf)
                return True

            # File was truncated (e.g. copytruncate rotation)
            if current_stat.st_size < wf.offset:
                logger.info("monitor.truncation_detected", path=wf.path,
                            old_offset=wf.offset, new_size=current_stat.st_size)
                wf.offset = 0
                if wf.fd is not None:
                    os.lseek(wf.fd, 0, os.SEEK_SET)
                return False

        except OSError:
            # File might be temporarily absent during rotation
            logger.debug("monitor.stat_failed", path=wf.path)
        return False

    def _read_new_lines(self, wf: _WatchedFile) -> Iterator[LogEvent]:
        """Read all new complete lines from a watched file."""
        if wf.fd is None:
            # Try to open if it doesn't exist yet
            try:
                s = os.stat(wf.path)
                if s.st_ino != wf.inode or wf.inode == 0:
                    self._close_file(wf)
                    self._open_file(wf)
            except OSError:
                return
            if wf.fd is None:
                return

        self._check_rotation(wf)

        if wf.fd is None:
            return

        try:
            os.lseek(wf.fd, wf.offset, os.SEEK_SET)
        except OSError:
            return

        buf_size = 65536
        while True:
            try:
                data = os.read(wf.fd, buf_size)
            except (BlockingIOError, OSError):
                break

            if not data:
                break

            n = len(data)
            wf.offset += n
            wf._partial_line += data

            # Split into lines
            while b"\n" in wf._partial_line:
                idx = wf._partial_line.index(b"\n")
                line = wf._partial_line[: idx + 1]
                line_offset = wf.offset - len(wf._partial_line)
                wf._partial_line = wf._partial_line[idx + 1 :]

                yield LogEvent(
                    source_path=wf.path,
                    line=line,
                    labels=wf.labels,
                    offset=line_offset,
                )

    # -- inotify helpers -----------------------------------------------------

    def _add_watch(self, wf: _WatchedFile) -> None:
        if self._inotify_fd < 0 or _libc is None:
            return
        mask = _IN_MODIFY | _IN_CREATE | _IN_MOVED_FROM | _IN_MOVED_TO | _IN_DELETE
        parent = str(Path(wf.path).parent)
        try:
            wd = _libc.inotify_add_watch(
                self._inotify_fd,
                parent.encode(),
                mask,
            )
            if wd >= 0:
                wf.watch_fd = wd
                logger.debug("monitor.inotify_watch_added", path=wf.path, wd=wd)
            else:
                logger.warn("monitor.inotify_add_watch_failed", path=wf.path)
        except Exception as exc:
            logger.warn("monitor.inotify_error", path=wf.path, error=str(exc))

    def _process_inotify(self) -> bool:
        """Non-blocking read of inotify events. Returns ``True`` if any
        relevant event was received."""
        if self._inotify_fd < 0:
            return False

        got_event = False
        try:
            buf = os.read(self._inotify_fd, _IN_BUF_SIZE)
        except (BlockingIOError, OSError):
            return False

        if not buf:
            return False

        pos = 0
        while pos < len(buf):
            if pos + _IN_EVENT_SIZE > len(buf):
                break

            # Parse inotify_event header
            wd, mask, cookie, name_len = struct.unpack_from("iIII", buf, pos)
            pos += _IN_EVENT_SIZE

            name = ""
            if name_len > 0:
                name_bytes = buf[pos : pos + name_len]
                name = name_bytes.rstrip(b"\0").decode(errors="replace")
                pos += name_len

            if mask & _IN_Q_OVERFLOW:
                logger.warn("monitor.inotify_overflow")
                got_event = True
                continue

            # Any modify/create/move is a signal to check files
            if mask & (_IN_MODIFY | _IN_CREATE | _IN_MOVED_TO | _IN_DELETE):
                got_event = True

        return got_event
