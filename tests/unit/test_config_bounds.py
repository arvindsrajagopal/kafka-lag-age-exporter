"""Unit tests for `config.py` rejecting non-finite numeric settings."""

from __future__ import annotations

from pathlib import Path

import pytest

from kafka_lag_age_exporter.config import ConfigError, load_settings

_FLOAT_SETTINGS = (
    "COLLECTION_INTERVAL_SECONDS",
    "OFFSETS_CATCHUP_TIMEOUT_SECONDS",
    "WATERMARK_COLLECTION_DEADLINE_SECONDS",
    "MAX_PAIR_SKEW_SECONDS",
    "SNAPSHOT_GRACE_SECONDS",
    "LAG_AGE_FINE_HISTORY_SECONDS",
    "LAG_AGE_COARSE_STEP_SECONDS",
    "LAG_AGE_MAX_HISTORY_SECONDS",
    "METRICS_TLS_RELOAD_INTERVAL_SECONDS",
)
_INT_SETTINGS = (
    "WATERMARK_REQUEST_TIMEOUT_MS",
    "WATERMARK_BATCH_SIZE",
    "MAX_WATERMARK_BATCHES_IN_FLIGHT",
    "MAX_GROUP_PARTITIONS",
    "STATE_GC_CYCLES",
    "METRICS_PORT",
    "PROBE_PORT",
)
_NON_FINITE = ("nan", "inf", "-inf")


@pytest.fixture
def base_env(tmp_path: Path) -> dict[str, str]:
    files = {}
    for name in ("cert.pem", "key.pem", "ca.pem"):
        path = tmp_path / name
        path.write_text("placeholder")
        files[name] = str(path)
    return {
        "CLUSTER_NAME": "prod-east",
        "METRICS_HOST": "metrics.internal",
        "METRICS_TLS_CERT_FILE": files["cert.pem"],
        "METRICS_TLS_KEY_FILE": files["key.pem"],
        "METRICS_CLIENT_CA_FILE": files["ca.pem"],
        "PROBE_HOST": "probes.internal",
    }


@pytest.mark.parametrize("value", _NON_FINITE)
@pytest.mark.parametrize("name", _FLOAT_SETTINGS)
def test_float_setting_rejects_non_finite(base_env: dict[str, str], name: str, value: str) -> None:
    base_env[name] = value
    with pytest.raises(ConfigError, match=name):
        load_settings(base_env)


@pytest.mark.parametrize("value", ["NaN", "Infinity", "-INF"])
def test_non_finite_check_ignores_case(base_env: dict[str, str], value: str) -> None:
    base_env["SNAPSHOT_GRACE_SECONDS"] = value
    with pytest.raises(ConfigError, match="SNAPSHOT_GRACE_SECONDS must be a finite number"):
        load_settings(base_env)


@pytest.mark.parametrize("value", _NON_FINITE)
@pytest.mark.parametrize("name", _INT_SETTINGS)
def test_int_setting_rejects_non_finite(base_env: dict[str, str], name: str, value: str) -> None:
    base_env[name] = value
    with pytest.raises(ConfigError, match=name):
        load_settings(base_env)
