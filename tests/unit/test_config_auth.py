"""Unit tests for Kafka authentication validation across property sources.

Split from `test_config.py` only to stay under its size cap.
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest

from kafka_lag_age_exporter.config import ConfigError, build_kafka_client_properties


def test_gssapi_set_in_the_properties_file_is_rejected(tmp_path: Path) -> None:
    client_config = tmp_path / "client.conf"
    client_config.write_text("sasl.mechanisms=GSSAPI\n")
    env = {"KAFKA_BOOTSTRAP_SERVERS": "broker:9092", "KAFKA_PROPERTIES_FILE": str(client_config)}

    with pytest.raises(ConfigError, match=r"^sasl\.mechanisms=GSSAPI is not supported$"):
        build_kafka_client_properties(env, "monitor-group")


def test_conflicting_mechanism_spellings_across_sources_are_rejected(tmp_path: Path) -> None:
    """One spelling in the file, the other in the environment: they must agree."""
    client_config = tmp_path / "client.conf"
    client_config.write_text("sasl.mechanism=PLAIN\n")
    env = {
        "KAFKA_BOOTSTRAP_SERVERS": "broker:9092",
        "KAFKA_PROPERTIES_FILE": str(client_config),
        "KAFKA_SASL_MECHANISMS": "GSSAPI",
    }

    with pytest.raises(ConfigError, match="both set, to different values"):
        build_kafka_client_properties(env, "monitor-group")


def test_a_lowercase_sasl_protocol_still_requires_a_mechanism() -> None:
    """librdkafka's default mechanism is GSSAPI, so a SASL protocol must name one."""
    env = {"KAFKA_BOOTSTRAP_SERVERS": "broker:9092", "KAFKA_SECURITY_PROTOCOL": "sasl_ssl"}

    with pytest.raises(ConfigError, match=r"requires sasl\.mechanism"):
        build_kafka_client_properties(env, "monitor-group")


_VERIFY = "enable.ssl.certificate.verification"
_HOSTNAME = "ssl.endpoint.identification.algorithm"
_SAFE = {_VERIFY: "true", _HOSTNAME: "https"}
_DISABLING = [
    *((_VERIFY, value) for value in ("false", " FALSE ", "f", "F", "0")),
    *((_HOSTNAME, value) for value in ("none", " None ", "NONE")),
]
_KEEPING = [(_VERIFY, "true"), (_VERIFY, " TRUE "), (_HOSTNAME, "https")]


def _env_name(key: str) -> str:
    return "KAFKA_" + key.upper().replace(".", "_")


def _env_with(tmp_path: Path, file_lines: str = "", **extra: str) -> dict[str, str]:
    client_config = tmp_path / "client.conf"
    client_config.write_text(file_lines)
    return {
        "KAFKA_BOOTSTRAP_SERVERS": "broker:9092",
        "KAFKA_PROPERTIES_FILE": str(client_config),
        **extra,
    }


def _rejection(key: str) -> str:
    """The message names the property only, never the rejected value."""
    return rf"^{re.escape(key)} may not disable TLS verification$"


@pytest.mark.parametrize(("key", "value"), _DISABLING)
def test_disabling_tls_verification_in_the_environment_is_rejected(
    tmp_path: Path, key: str, value: str
) -> None:
    env = _env_with(tmp_path, **{_env_name(key): value})

    with pytest.raises(ConfigError, match=_rejection(key)):
        build_kafka_client_properties(env, "monitor-group")


@pytest.mark.parametrize(("key", "value"), _DISABLING)
def test_disabling_tls_verification_in_the_properties_file_is_rejected(
    tmp_path: Path, key: str, value: str
) -> None:
    env = _env_with(tmp_path, f"{key}={value}\n")

    with pytest.raises(ConfigError, match=_rejection(key)):
        build_kafka_client_properties(env, "monitor-group")


@pytest.mark.parametrize(("key", "value"), _DISABLING)
def test_an_environment_value_disabling_tls_verification_overrides_the_file(
    tmp_path: Path, key: str, value: str
) -> None:
    env = _env_with(tmp_path, f"{key}={_SAFE[key]}\n", **{_env_name(key): value})

    with pytest.raises(ConfigError, match=_rejection(key)):
        build_kafka_client_properties(env, "monitor-group")


@pytest.mark.parametrize(("key", "value"), _DISABLING)
def test_an_environment_value_restoring_tls_verification_overrides_the_file(
    tmp_path: Path, key: str, value: str
) -> None:
    env = _env_with(tmp_path, f"{key}={value}\n", **{_env_name(key): _SAFE[key]})

    consumer, _ = build_kafka_client_properties(env, "monitor-group")

    assert consumer[key] == _SAFE[key]


@pytest.mark.parametrize(("key", "value"), _KEEPING)
def test_values_keeping_tls_verification_are_accepted(tmp_path: Path, key: str, value: str) -> None:
    env_only = _env_with(tmp_path, **{_env_name(key): value})
    consumer, _ = build_kafka_client_properties(env_only, "monitor-group")
    assert consumer[key].strip() == value.strip()

    from_file = _env_with(tmp_path, f"{key}={value}\n")
    consumer, _ = build_kafka_client_properties(from_file, "monitor-group")
    assert consumer[key].strip() == value.strip()


def test_absent_tls_verification_properties_are_accepted(tmp_path: Path) -> None:
    consumer, _ = build_kafka_client_properties(_env_with(tmp_path), "monitor-group")

    assert _VERIFY not in consumer and _HOSTNAME not in consumer
