"""Unit tests for startup version logging and config dump."""

from __future__ import annotations

import json
import logging
from pathlib import Path

import confluent_kafka
import pytest

from kafka_lag_age_exporter import config, log
from kafka_lag_age_exporter.__main__ import log_startup_config


@pytest.fixture
def cert_files(tmp_path: Path) -> dict[str, str]:
    files = {}
    for name in ("cert.pem", "key.pem", "ca.pem"):
        path = tmp_path / name
        path.write_text("placeholder")
        files[name] = str(path)
    return files


@pytest.fixture
def env(cert_files: dict[str, str]) -> dict[str, str]:
    return {
        "CLUSTER_NAME": "prod-east",
        "METRICS_HOST": "metrics.internal",
        "METRICS_TLS_CERT_FILE": cert_files["cert.pem"],
        "METRICS_TLS_KEY_FILE": cert_files["key.pem"],
        "METRICS_CLIENT_CA_FILE": cert_files["ca.pem"],
        "PROBE_HOST": "probes.internal",
        "KAFKA_BOOTSTRAP_SERVERS": "broker:9092",
        "KAFKA_SECURITY_PROTOCOL": "SASL_SSL",
        "KAFKA_SASL_MECHANISM": "PLAIN",
        "KAFKA_SASL_USERNAME": "exporter",
        "KAFKA_SASL_PASSWORD": "hunter2",
    }


def test_log_startup_config_reports_versions_and_redacts_secrets(
    env: dict[str, str], capsys: pytest.CaptureFixture[str]
) -> None:
    log.configure_logging()
    try:
        settings = config.load_settings(env)
        log_startup_config(*config.build_kafka_client_properties(env, settings.monitoring_group_id))
    finally:
        logging.getLogger().handlers.clear()

    raw_output = capsys.readouterr().out.strip()
    payload = json.loads(raw_output)

    assert payload["confluent_kafka_version"] == confluent_kafka.version()
    assert payload["librdkafka_version"] == confluent_kafka.libversion()[0]
    assert "hunter2" not in raw_output
    assert payload["consumer_properties"]["sasl.password"] != "hunter2"
    assert payload["admin_properties"]["sasl.password"] != "hunter2"
    assert payload["consumer_properties"]["bootstrap.servers"] == "broker:9092"
