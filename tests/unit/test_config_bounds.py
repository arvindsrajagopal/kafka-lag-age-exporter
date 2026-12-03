"""Unit tests for `config.py` bounds: finite values, fixed minimums, and rejections that name
the setting without echoing its value."""

from __future__ import annotations

from pathlib import Path

import pytest

from kafka_lag_age_exporter.config import ConfigError, build_kafka_client_properties, load_settings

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


@pytest.mark.parametrize(
    ("name", "value"),
    [
        ("METRICS_TLS_RELOAD_INTERVAL_SECONDS", "0.99"),
        ("METRICS_TLS_RELOAD_INTERVAL_SECONDS", "0"),
        ("WATERMARK_REQUEST_TIMEOUT_MS", "0"),
        ("WATERMARK_REQUEST_TIMEOUT_MS", "-1"),
        ("SNAPSHOT_GRACE_SECONDS", "-0.1"),
    ],
)
def test_setting_below_minimum_is_rejected(base_env: dict[str, str], name: str, value: str) -> None:
    base_env[name] = value
    with pytest.raises(ConfigError, match=f"{name} must be"):
        load_settings(base_env)


@pytest.mark.parametrize("value", ["1", "2"])
def test_reload_interval_at_or_above_minimum_is_accepted(
    base_env: dict[str, str], value: str
) -> None:
    base_env["METRICS_TLS_RELOAD_INTERVAL_SECONDS"] = value
    assert load_settings(base_env).metrics_tls_reload_interval_seconds == float(value)


def test_request_timeout_of_one_ms_is_accepted(base_env: dict[str, str]) -> None:
    base_env["WATERMARK_REQUEST_TIMEOUT_MS"] = "1"
    assert load_settings(base_env).watermark_request_timeout_ms == 1


@pytest.mark.parametrize(("value", "fail_closed"), [("0", None), ("2.5", None), ("2.5", "false")])
def test_snapshot_grace_at_or_above_zero_is_accepted(
    base_env: dict[str, str], value: str, fail_closed: str | None
) -> None:
    base_env["SNAPSHOT_GRACE_SECONDS"] = value
    if fail_closed is not None:
        base_env["FAIL_CLOSED"] = fail_closed
    assert load_settings(base_env).snapshot_grace_seconds == float(value)


def test_infinite_reload_interval_is_rejected(base_env: dict[str, str]) -> None:
    base_env["METRICS_TLS_RELOAD_INTERVAL_SECONDS"] = "inf"
    with pytest.raises(ConfigError, match="METRICS_TLS_RELOAD_INTERVAL_SECONDS"):
        load_settings(base_env)


@pytest.mark.parametrize("value", ["0", "65536", "-1"])
@pytest.mark.parametrize("name", ["METRICS_PORT", "PROBE_PORT"])
def test_port_outside_valid_range_is_rejected(
    base_env: dict[str, str], name: str, value: str
) -> None:
    base_env[name] = value
    with pytest.raises(ConfigError, match=f"{name} must be between 1 and 65535"):
        load_settings(base_env)


@pytest.mark.parametrize("value", ["1", "65535"])
@pytest.mark.parametrize(
    ("name", "field"), [("METRICS_PORT", "metrics_port"), ("PROBE_PORT", "probe_port")]
)
def test_port_at_range_edge_is_accepted(
    base_env: dict[str, str], name: str, field: str, value: str
) -> None:
    base_env[name] = value
    assert getattr(load_settings(base_env), field) == int(value)


def test_default_ports_are_accepted(base_env: dict[str, str]) -> None:
    settings = load_settings(base_env)
    assert (settings.metrics_port, settings.probe_port) == (9443, 8080)


def test_listeners_on_same_host_and_port_are_rejected(base_env: dict[str, str]) -> None:
    base_env.update(PROBE_HOST="shared.internal", METRICS_HOST="shared.internal")
    base_env.update(PROBE_PORT="9100", METRICS_PORT="9100")
    with pytest.raises(ConfigError) as excinfo:
        load_settings(base_env)
    message = str(excinfo.value)
    for name in ("METRICS_HOST", "METRICS_PORT", "PROBE_HOST", "PROBE_PORT"):
        assert name in message
    assert "shared.internal" not in message
    assert "9100" not in message


def test_listeners_on_same_port_different_hosts_are_accepted(base_env: dict[str, str]) -> None:
    base_env.update(PROBE_PORT="9100", METRICS_PORT="9100")
    settings = load_settings(base_env)
    assert (settings.metrics_port, settings.probe_port) == (9100, 9100)


@pytest.mark.parametrize("value", ["", " ", "\t"])
def test_blank_monitoring_group_id_is_rejected(base_env: dict[str, str], value: str) -> None:
    base_env["MONITORING_GROUP_ID"] = value
    with pytest.raises(ConfigError, match="MONITORING_GROUP_ID must not be empty"):
        load_settings(base_env)


def test_unset_monitoring_group_id_uses_default(base_env: dict[str, str]) -> None:
    assert load_settings(base_env).monitoring_group_id == "kafka-lag-age-exporter-prod-east"


@pytest.mark.parametrize("value", ["lag-age-monitor", " lag-age-monitor "])
def test_monitoring_group_id_is_kept_unchanged(base_env: dict[str, str], value: str) -> None:
    base_env["MONITORING_GROUP_ID"] = value
    assert load_settings(base_env).monitoring_group_id == value


def test_listeners_on_same_host_different_ports_are_accepted(base_env: dict[str, str]) -> None:
    base_env.update(PROBE_HOST="shared.internal", METRICS_HOST="shared.internal")
    settings = load_settings(base_env)
    assert settings.metrics_host == settings.probe_host == "shared.internal"


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("DEBUG", "DEBUG"),
        ("INFO", "INFO"),
        ("WARNING", "WARNING"),
        ("ERROR", "ERROR"),
        ("CRITICAL", "CRITICAL"),
        ("debug", "DEBUG"),
        (" Info ", "INFO"),
        ("\tcritical\n", "CRITICAL"),
    ],
)
def test_standard_log_levels_are_accepted(
    base_env: dict[str, str], value: str, expected: str
) -> None:
    base_env["LOG_LEVEL"] = value
    assert load_settings(base_env).log_level == expected


@pytest.mark.parametrize("value", ["TRACE", "WARN", "", " ", "verbose", "10", "NOTSET", "FATAL"])
def test_other_log_levels_are_rejected(base_env: dict[str, str], value: str) -> None:
    base_env["LOG_LEVEL"] = value
    expected = "LOG_LEVEL must be one of DEBUG, INFO, WARNING, ERROR, CRITICAL"
    with pytest.raises(ConfigError, match=expected):
        load_settings(base_env)


def test_rejected_log_level_is_not_echoed(base_env: dict[str, str]) -> None:
    base_env["LOG_LEVEL"] = "secretish-value"
    with pytest.raises(ConfigError) as excinfo:
        load_settings(base_env)
    assert "secretish" not in str(excinfo.value).lower()


_MARKER = "zz-marker-91"
_BOOL_SETTINGS = ("ALLOW_PAIR_SKEW_BELOW_RECOMMENDED", "FAIL_CLOSED", "DIAGNOSTIC_METRICS_ENABLED")
_REGEX_SETTINGS = ("GROUP_ALLOWLIST", "GROUP_DENYLIST", "TOPIC_ALLOWLIST", "TOPIC_DENYLIST")
_REJECTED_VALUES = [
    *((name, _MARKER) for name in (*_FLOAT_SETTINGS, *_INT_SETTINGS, *_BOOL_SETTINGS)),
    ("LOG_LEVEL", _MARKER),
    *((name, f"(?P<{_MARKER}>a)") for name in _REGEX_SETTINGS),
    ("COLLECTION_INTERVAL_SECONDS", "98765"),
    ("OFFSETS_CATCHUP_TIMEOUT_SECONDS", "98765"),
    ("WATERMARK_COLLECTION_DEADLINE_SECONDS", "98765"),
    ("WATERMARK_COLLECTION_DEADLINE_SECONDS", "-4321"),
    ("WATERMARK_REQUEST_TIMEOUT_MS", "98765"),
    ("WATERMARK_REQUEST_TIMEOUT_MS", "-4321"),
    ("MAX_PAIR_SKEW_SECONDS", "4.321"),
    ("SNAPSHOT_GRACE_SECONDS", "-4321"),
    ("LAG_AGE_FINE_HISTORY_SECONDS", "43.21"),
    ("LAG_AGE_FINE_HISTORY_SECONDS", "98765"),
    ("LAG_AGE_COARSE_STEP_SECONDS", "98765"),
    ("LAG_AGE_COARSE_STEP_SECONDS", "4.321"),
    ("LAG_AGE_MAX_HISTORY_SECONDS", "98765432"),
    ("LAG_AGE_MAX_HISTORY_SECONDS", "1234.5"),
    ("WATERMARK_BATCH_SIZE", "98765"),
    ("MAX_WATERMARK_BATCHES_IN_FLIGHT", "98765"),
    ("MAX_GROUP_PARTITIONS", "-4321"),
    ("STATE_GC_CYCLES", "-4321"),
    ("METRICS_TLS_RELOAD_INTERVAL_SECONDS", "-4321"),
    ("METRICS_PORT", "98765"),
    ("PROBE_PORT", "98765"),
]


@pytest.mark.parametrize(("name", "value"), _REJECTED_VALUES)
def test_rejected_value_is_not_echoed(base_env: dict[str, str], name: str, value: str) -> None:
    base_env[name] = value
    with pytest.raises(ConfigError) as excinfo:
        load_settings(base_env)
    message = str(excinfo.value)
    assert name in message
    assert (_MARKER if _MARKER in value else value) not in message


@pytest.mark.parametrize(
    "name", ["METRICS_TLS_CERT_FILE", "METRICS_TLS_KEY_FILE", "METRICS_CLIENT_CA_FILE"]
)
def test_missing_file_path_is_not_echoed(
    base_env: dict[str, str], tmp_path: Path, name: str
) -> None:
    base_env[name] = str(tmp_path / f"{_MARKER}.pem")
    with pytest.raises(ConfigError) as excinfo:
        load_settings(base_env)
    message = str(excinfo.value)
    assert name in message
    assert _MARKER not in message


def test_properties_file_path_is_not_echoed(tmp_path: Path) -> None:
    malformed_file = tmp_path / f"{_MARKER}-malformed.cfg"
    malformed_file.write_text("no-separator\n")
    for path in (tmp_path / f"{_MARKER}.cfg", malformed_file):
        env = {"KAFKA_PROPERTIES_FILE": str(path), "KAFKA_BOOTSTRAP_SERVERS": "b:9092"}
        with pytest.raises(ConfigError) as excinfo:
            build_kafka_client_properties(env, "g")
        message = str(excinfo.value)
        assert "KAFKA_PROPERTIES_FILE" in message
        assert _MARKER not in message


def test_security_protocol_value_is_not_echoed() -> None:
    env = {"KAFKA_BOOTSTRAP_SERVERS": "b:9092", "KAFKA_SECURITY_PROTOCOL": f"SASL_{_MARKER}"}
    with pytest.raises(ConfigError) as excinfo:
        build_kafka_client_properties(env, "g")
    message = str(excinfo.value)
    assert "security.protocol" in message
    assert _MARKER not in message
