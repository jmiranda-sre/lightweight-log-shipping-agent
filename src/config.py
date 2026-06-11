"""Configuration loading, validation, and defaults for Log Shipping Agent.

Reads config.yaml, validates types and ranges, resolves environment variables,
and exposes an immutable dataclass-based config to all other modules.
"""

from __future__ import annotations

import os
import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml

# ---------------------------------------------------------------------------
# Env-var interpolation: ${VAR_NAME} or ${VAR_NAME:-default}
# ---------------------------------------------------------------------------
_ENV_PATTERN = re.compile(r"\$\{([^}]+)\}")


def _resolve_env(value: str) -> str:
    """Replace ``${VAR}`` and ``${VAR:-default}`` tokens with env values."""
    def _replace(m: re.Match) -> str:
        expr = m.group(1)
        if ":-" in expr:
            var, default = expr.split(":-", 1)
            return os.environ.get(var, default)
        return os.environ.get(expr, m.group(0))
    return _ENV_PATTERN.sub(_replace, value)


def _deep_resolve(obj: Any) -> Any:
    """Recursively resolve env vars in all string values."""
    if isinstance(obj, str):
        return _resolve_env(obj)
    if isinstance(obj, dict):
        return {k: _deep_resolve(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_deep_resolve(i) for i in obj]
    return obj


# ---------------------------------------------------------------------------
# Immutable configuration dataclasses
# ---------------------------------------------------------------------------
@dataclass(frozen=True)
class LogSourceConfig:
    path: str
    rotation_pattern: str = "*.log"
    labels: dict[str, str] = field(default_factory=dict)


@dataclass(frozen=True)
class AgentConfig:
    hostname: str = "localhost"
    pid_file: str = "/var/run/log-shipping-agent.pid"
    health_port: int = 9700
    max_memory_mb: int = 20
    memory_check_interval: int = 30


@dataclass(frozen=True)
class LogsConfig:
    sources: tuple[LogSourceConfig, ...] = ()
    read_chunk_size: int = 262144
    max_lines_per_chunk: int = 5000
    flush_interval: int = 10


@dataclass(frozen=True)
class StorageConfig:
    data_dir: str = "/var/lib/log-shipping-agent"
    max_disk_mb: int = 500
    backpressure_strategy: str = "pause_ingest"
    retention_days: int = 7


@dataclass(frozen=True)
class RetryConfig:
    max_retries: int = 5
    base_delay: float = 1.0
    max_delay: float = 60.0
    jitter: float = 0.25


@dataclass(frozen=True)
class SenderConfig:
    endpoint_url: str = "http://localhost:9200/_bulk"
    headers: dict[str, str] = field(default_factory=lambda: {
        "Content-Type": "application/octet-stream",
    })
    tls_verify: bool = True
    timeout: float = 10.0
    max_concurrent: int = 2
    retry: RetryConfig = field(default_factory=RetryConfig)
    max_payload_size: int = 1_048_576


@dataclass(frozen=True)
class CompressorConfig:
    algorithm: str = "zlib"
    level: int = 6


@dataclass(frozen=True)
class LoggingConfig:
    level: str = "info"
    output: str = "stderr"
    structured: bool = True


@dataclass(frozen=True)
class AppConfig:
    agent: AgentConfig = field(default_factory=AgentConfig)
    logs: LogsConfig = field(default_factory=LogsConfig)
    storage: StorageConfig = field(default_factory=StorageConfig)
    sender: SenderConfig = field(default_factory=SenderConfig)
    compressor: CompressorConfig = field(default_factory=CompressorConfig)
    logging: LoggingConfig = field(default_factory=LoggingConfig)


# ---------------------------------------------------------------------------
# Validation helpers
# ---------------------------------------------------------------------------
_VALID_ALGORITHMS = {"zlib", "gzip", "none"}
_VALID_BP_STRATEGIES = {"drop_oldest", "pause_ingest"}
_VALID_LOG_LEVELS = {"debug", "info", "warn", "error"}


class ConfigError(Exception):
    """Raised when configuration is invalid or cannot be loaded."""


def _validate(cfg_dict: dict[str, Any]) -> None:
    """Raise ``ConfigError`` on invalid values."""
    comp = cfg_dict.get("compressor", {})
    algo = comp.get("algorithm", "zlib")
    if algo not in _VALID_ALGORITHMS:
        raise ConfigError(f"compressor.algorithm must be one of {_VALID_ALGORITHMS}, got '{algo}'")
    lvl = comp.get("level", 6)
    if not (0 <= lvl <= 9):
        raise ConfigError(f"compressor.level must be 0–9, got {lvl}")

    bp = cfg_dict.get("storage", {}).get("backpressure_strategy", "pause_ingest")
    if bp not in _VALID_BP_STRATEGIES:
        raise ConfigError(f"storage.backpressure_strategy must be one of {_VALID_BP_STRATEGIES}, got '{bp}'")

    log_lvl = cfg_dict.get("logging", {}).get("level", "info")
    if log_lvl not in _VALID_LOG_LEVELS:
        raise ConfigError(f"logging.level must be one of {_VALID_LOG_LEVELS}, got '{log_lvl}'")

    src_list = cfg_dict.get("logs", {}).get("sources", [])
    for i, src in enumerate(src_list):
        p = src.get("path", "")
        if not p:
            raise ConfigError(f"logs.sources[{i}].path is required")

    mem = cfg_dict.get("agent", {}).get("max_memory_mb", 20)
    if mem < 5:
        raise ConfigError(f"agent.max_memory_mb must be >= 5, got {mem}")

    chunk = cfg_dict.get("logs", {}).get("read_chunk_size", 262144)
    if chunk < 4096:
        raise ConfigError(f"logs.read_chunk_size must be >= 4096, got {chunk}")


# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------
def load_config(path: str | Path) -> AppConfig:
    """Load, resolve env vars, validate, and return frozen ``AppConfig``."""
    p = Path(path)
    if not p.exists():
        raise ConfigError(f"Config file not found: {p}")

    with p.open("r", encoding="utf-8") as fh:
        raw = yaml.safe_load(fh) or {}

    resolved = _deep_resolve(raw)
    _validate(resolved)
    return _build_config(resolved)


def load_config_from_dict(data: dict[str, Any]) -> AppConfig:
    """Build ``AppConfig`` from an already-parsed dict (useful for tests)."""
    resolved = _deep_resolve(data)
    _validate(resolved)
    return _build_config(resolved)


def _build_config(d: dict[str, Any]) -> AppConfig:
    """Construct nested dataclasses from a validated dict."""
    agent_d = d.get("agent", {})
    logs_d = d.get("logs", {})
    storage_d = d.get("storage", {})
    sender_d = d.get("sender", {})
    comp_d = d.get("compressor", {})
    log_d = d.get("logging", {})

    retry_d = sender_d.get("retry", {})
    retry_cfg = RetryConfig(
        max_retries=int(retry_d.get("max_retries", 5)),
        base_delay=float(retry_d.get("base_delay", 1.0)),
        max_delay=float(retry_d.get("max_delay", 60.0)),
        jitter=float(retry_d.get("jitter", 0.25)),
    )

    sources = tuple(
        LogSourceConfig(
            path=s.get("path", ""),
            rotation_pattern=s.get("rotation_pattern", "*.log"),
            labels=s.get("labels", {}),
        )
        for s in logs_d.get("sources", [])
    )

    return AppConfig(
        agent=AgentConfig(
            hostname=agent_d.get("hostname", "localhost"),
            pid_file=agent_d.get("pid_file", "/var/run/log-shipping-agent.pid"),
            health_port=int(agent_d.get("health_port", 9700)),
            max_memory_mb=int(agent_d.get("max_memory_mb", 20)),
            memory_check_interval=int(agent_d.get("memory_check_interval", 30)),
        ),
        logs=LogsConfig(
            sources=sources,
            read_chunk_size=int(logs_d.get("read_chunk_size", 262144)),
            max_lines_per_chunk=int(logs_d.get("max_lines_per_chunk", 5000)),
            flush_interval=int(logs_d.get("flush_interval", 10)),
        ),
        storage=StorageConfig(
            data_dir=storage_d.get("data_dir", "/var/lib/log-shipping-agent"),
            max_disk_mb=int(storage_d.get("max_disk_mb", 500)),
            backpressure_strategy=storage_d.get("backpressure_strategy", "pause_ingest"),
            retention_days=int(storage_d.get("retention_days", 7)),
        ),
        sender=SenderConfig(
            endpoint_url=sender_d.get("endpoint_url", "http://localhost:9200/_bulk"),
            headers=sender_d.get("headers", {"Content-Type": "application/octet-stream"}),
            tls_verify=bool(sender_d.get("tls_verify", True)),
            timeout=float(sender_d.get("timeout", 10.0)),
            max_concurrent=int(sender_d.get("max_concurrent", 2)),
            retry=retry_cfg,
            max_payload_size=int(sender_d.get("max_payload_size", 1_048_576)),
        ),
        compressor=CompressorConfig(
            algorithm=comp_d.get("algorithm", "zlib"),
            level=int(comp_d.get("level", 6)),
        ),
        logging=LoggingConfig(
            level=log_d.get("level", "info"),
            output=log_d.get("output", "stderr"),
            structured=bool(log_d.get("structured", True)),
        ),
    )
