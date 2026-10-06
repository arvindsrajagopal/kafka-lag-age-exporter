"""Unit tests for Kafka authentication validation across property sources.

Split from `test_config.py` only to stay under its size cap.
"""

from __future__ import annotations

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
