"""Broker fault injection against a real cluster.

A broker failing mid-`list_offsets()` yields `unavailable` for its
partitions, never a watermark.
"""

from __future__ import annotations

import subprocess
import time
from pathlib import Path

import pytest
from confluent_kafka import KafkaException
from confluent_kafka.admin import AdminClient
from conftest import bootstrap, produce_records, profile

from backlog_drain_exporter import watermarks

pytestmark = pytest.mark.integration

_ROOT = Path(__file__).resolve().parents[2]
_REQUEST_TIMEOUT_SECONDS = 3.0
_DEADLINE_SECONDS = 10.0
_RECOVERY_TIMEOUT_SECONDS = 30.0
_MAKE_TIMEOUT_SECONDS = 15.0


def _make(target: str) -> None:
    subprocess.run(  # noqa: S603 - fixed args, test-only cluster control via Makefile
        ["make", "-s", target, f"PROFILE={profile()}"],  # noqa: S607
        cwd=_ROOT,
        check=True,
        capture_output=True,
        timeout=_MAKE_TIMEOUT_SECONDS,
    )


def _wait_until_responsive(admin: AdminClient) -> None:
    deadline = time.monotonic() + _RECOVERY_TIMEOUT_SECONDS
    while time.monotonic() < deadline:
        try:
            admin.list_topics(timeout=2.0)
            return
        except KafkaException:
            time.sleep(0.5)
    raise AssertionError("broker did not become responsive again after unpause")


def _config() -> watermarks.WatermarkPhaseConfig:
    return watermarks.WatermarkPhaseConfig(
        batch_size=5000,
        max_batches_in_flight=4,
        request_timeout_seconds=_REQUEST_TIMEOUT_SECONDS,
        deadline_seconds=_DEADLINE_SECONDS,
    )


def test_broker_paused_mid_list_offsets_yields_unavailable(topic: str) -> None:
    produce_records(topic, count=3)
    admin = AdminClient({"bootstrap.servers": bootstrap()})
    # Establish the connection/metadata while the broker is still healthy, so the
    # failure below happens against an already-open request, not a fresh connect attempt.
    admin.list_topics(timeout=5.0)

    _make("pause")
    try:
        started = time.monotonic()
        results = watermarks.collect_watermarks(
            admin, [(topic, 0)], _config(), watermarks.WatermarkCollectorState()
        )
        elapsed = time.monotonic() - started
    finally:
        _make("unpause")
        _wait_until_responsive(AdminClient({"bootstrap.servers": bootstrap()}))

    assert elapsed <= _DEADLINE_SECONDS + 1.0, "watermark phase blocked past its deadline"
    result = results[(topic, 0)]
    assert isinstance(result, watermarks.WatermarkFailure)
