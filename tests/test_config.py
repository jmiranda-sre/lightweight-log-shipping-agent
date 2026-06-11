"""Tests for config module."""

import os
import tempfile
from pathlib import Path

import pytest
import yaml

from src.config import (
    AppConfig,
    ConfigError,
    load_config,
    load_config_from_dict,
    _resolve_env,
)


# ---------------------------------------------------------------------------
# Env var interpolation
# ---------------------------------------------------------------------------
class TestEnvResolution:
    def test_simple_var(self, monkeypatch):
        monkeypatch.setenv("TEST_HOST", "myhost")
        assert _resolve_env("${TEST_HOST}") == "myhost"

    def test_var_with_default_when_missing(self):
        assert _resolve_env("${MISSING_VAR:-fallback}") == "fallback"

    def test_var_with_default_when_set(self, monkeypatch):
        monkeypatch.setenv("EXISTING", "real")
        assert _resolve_env("${EXISTING:-ignored}") == "real"

    def test_no_env_vars(self):
        assert _resolve_env("plain text") == "plain text"

    def test_unresolved_var(self):
        # No env set, no default → token stays as-is
        assert _resolve_env("${TOTALLY_MISSING}") == "${TOTALLY_MISSING}"


# ---------------------------------------------------------------------------
# Validation
# ---------------------------------------------------------------------------
class TestValidation:
    def test_invalid_algorithm(self):
        with pytest.raises(ConfigError, match="algorithm"):
            load_config_from_dict({"compressor": {"algorithm": "brotli"}})

    def test_invalid_level_high(self):
        with pytest.raises(ConfigError, match="level"):
            load_config_from_dict({"compressor": {"level": 15}})

    def test_invalid_level_negative(self):
        with pytest.raises(ConfigError, match="level"):
            load_config_from_dict({"compressor": {"level": -1}})

    def test_invalid_backpressure(self):
        with pytest.raises(ConfigError, match="backpressure"):
            load_config_from_dict({"storage": {"backpressure_strategy": "explode"}})

    def test_invalid_log_level(self):
        with pytest.raises(ConfigError, match="logging.level"):
            load_config_from_dict({"logging": {"level": "verbose"}})

    def test_empty_source_path(self):
        with pytest.raises(ConfigError, match="path is required"):
            load_config_from_dict({"logs": {"sources": [{"path": ""}]}})

    def test_memory_too_low(self):
        with pytest.raises(ConfigError, match="max_memory_mb"):
            load_config_from_dict({"agent": {"max_memory_mb": 2}})

    def test_chunk_size_too_low(self):
        with pytest.raises(ConfigError, match="read_chunk_size"):
            load_config_from_dict({"logs": {"read_chunk_size": 100}})


# ---------------------------------------------------------------------------
# Loading
# ---------------------------------------------------------------------------
class TestLoadConfig:
    def test_load_from_yaml_file(self, tmp_path):
        cfg_data = {
            "agent": {"hostname": "testhost"},
            "logs": {
                "sources": [{"path": "/var/log/test.log", "labels": {"env": "test"}}]
            },
            "compressor": {"algorithm": "gzip", "level": 3},
        }
        cfg_path = tmp_path / "config.yaml"
        cfg_path.write_text(yaml.dump(cfg_data))

        cfg = load_config(cfg_path)
        assert isinstance(cfg, AppConfig)
        assert cfg.agent.hostname == "testhost"
        assert cfg.compressor.algorithm == "gzip"
        assert cfg.compressor.level == 3
        assert len(cfg.logs.sources) == 1
        assert cfg.logs.sources[0].path == "/var/log/test.log"

    def test_missing_file(self):
        with pytest.raises(ConfigError, match="not found"):
            load_config("/nonexistent/path.yaml")

    def test_defaults_on_empty_dict(self):
        cfg = load_config_from_dict({})
        assert cfg.agent.max_memory_mb == 20
        assert cfg.compressor.algorithm == "zlib"
        assert cfg.sender.timeout == 10.0
        assert cfg.storage.backpressure_strategy == "pause_ingest"

    def test_env_var_in_yaml(self, tmp_path, monkeypatch):
        monkeypatch.setenv("MY_ENDPOINT", "https://custom.endpoint/ship")
        cfg_data = {
            "sender": {"endpoint_url": "${MY_ENDPOINT}"},
            "logs": {"sources": [{"path": "/tmp/x.log"}]},
        }
        cfg_path = tmp_path / "config.yaml"
        cfg_path.write_text(yaml.dump(cfg_data))

        cfg = load_config(cfg_path)
        assert cfg.sender.endpoint_url == "https://custom.endpoint/ship"

    def test_config_is_frozen(self):
        cfg = load_config_from_dict({})
        with pytest.raises(AttributeError):
            cfg.agent.hostname = "modified"  # type: ignore
