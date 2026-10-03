"""Watermark collector integration tests against a real cluster.

With an open transaction the result is the high watermark, not the LSO; an
unknown topic yields `unavailable`.
"""

from __future__ import annotations

import pytest
from confluent_kafka.admin import AdminClient
from conftest import bootstrap, produce_records, produce_transactional_open, unique

from backlog_drain_exporter import watermarks

pytestmark = pytest.mark.integration

_GENEROUS_DEADLINE = 30.0


def _config() -> watermarks.WatermarkPhaseConfig:
    return watermarks.WatermarkPhaseConfig(
        batch_size=5000,
        max_batches_in_flight=4,
        request_timeout_seconds=10.0,
        deadline_seconds=_GENEROUS_DEADLINE,
    )


def test_open_transaction_reports_high_watermark_not_lso(topic: str) -> None:
    committed_count = 3
    open_txn_count = 3
    produce_records(topic, count=committed_count)
    open_producer = produce_transactional_open(topic, count=open_txn_count)

    try:
        admin = AdminClient({"bootstrap.servers": bootstrap()})
        results = watermarks.collect_watermarks(
            admin, [(topic, 0)], _config(), watermarks.WatermarkCollectorState()
        )
    finally:
        open_producer.abort_transaction()

    result = results[(topic, 0)]
    assert isinstance(result, watermarks.WatermarkSuccess)
    # A last-stable-offset read would stall at `committed_count`, behind the open transaction.
    assert result.offset == committed_count + open_txn_count


def test_unknown_topic_yields_failure() -> None:
    admin = AdminClient({"bootstrap.servers": bootstrap()})
    missing_topic = unique("itest-missing-topic")

    results = watermarks.collect_watermarks(
        admin, [(missing_topic, 0)], _config(), watermarks.WatermarkCollectorState()
    )

    result = results[(missing_topic, 0)]
    assert isinstance(result, watermarks.WatermarkFailure)
    assert result.reason == "unknown_topic"
