"""Unit tests for log.py."""

from __future__ import annotations

import json
import logging

import pytest

from kafka_lag_age_exporter.log import (
    JsonFormatter,
    configure_logging,
    is_secret_field,
    redact_fields,
)


@pytest.mark.parametrize(
    "name",
    [
        "sasl.password",
        "ssl.truststore.password",
        "client.secret",
        "ssl.key.password",
        "ssl.keystore.key",
        "oauth.token",
        "sasl.jaas.config",
    ],
)
def test_is_secret_field_matches_every_spec_pattern(name: str) -> None:
    assert is_secret_field(name)


@pytest.mark.parametrize(
    "name",
    [
        "ssl.key.location",
        "ssl.keystore.location",
        "bootstrap.servers",
        "client.id",
    ],
)
def test_is_secret_field_excludes_location_and_unrelated_names(name: str) -> None:
    assert not is_secret_field(name)


def test_redact_fields_replaces_only_secret_values() -> None:
    fields = {"sasl.password": "hunter2", "client.id": "exporter-1"}

    redacted = redact_fields(fields)

    assert redacted["sasl.password"] != "hunter2"
    assert redacted["client.id"] == "exporter-1"


def test_json_formatter_emits_valid_json_and_redacts_extra_fields() -> None:
    record = logging.LogRecord(
        name="test",
        level=logging.INFO,
        pathname=__file__,
        lineno=1,
        msg="startup",
        args=(),
        exc_info=None,
    )
    record.__dict__["sasl.password"] = "hunter2"
    record.__dict__["client.id"] = "exporter-1"

    payload = json.loads(JsonFormatter().format(record))

    assert payload["message"] == "startup"
    assert payload["level"] == "INFO"
    assert payload["sasl.password"] != "hunter2"
    assert payload["client.id"] == "exporter-1"


def test_configure_logging_writes_json_to_stdout(capsys: pytest.CaptureFixture[str]) -> None:
    configure_logging()
    try:
        logging.getLogger("test.startup").info("hello", extra={"sasl.password": "hunter2"})
    finally:
        logging.getLogger().handlers.clear()

    payload = json.loads(capsys.readouterr().out.strip())

    assert payload["message"] == "hello"
    assert payload["sasl.password"] != "hunter2"
