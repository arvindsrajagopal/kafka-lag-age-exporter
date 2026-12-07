"""A running exporter against a real cluster: it never commits offsets, its group-partition
capacity rejects and later admits keys, and a denylisted group is never exported.
"""

from __future__ import annotations

import re
import time
from collections.abc import Callable
from pathlib import Path

import pytest
from confluent_kafka import ConsumerGroupTopicPartitions, KafkaError, KafkaException
from confluent_kafka.admin import AdminClient
from conftest import commit_as, commit_offset, produce_records, unique
from exporter_harness import (
    RunningExporter,
    metric_value,
    metrics_text,
    running_exporter,
    state_keys,
    wait_for_groups,
)

pytestmark = pytest.mark.integration

COLLECTION_INTERVAL_SECONDS = 2
WAIT_TIMEOUT_SECONDS = 60.0
_REJECTED = "kafka_lag_age_exporter_state_capacity_rejected_total"
_EXCEEDED = "kafka_lag_age_exporter_state_capacity_exceeded"


def _committed_offsets(admin: AdminClient, group: str) -> dict[tuple[str, int], int]:
    """Every committed offset of `group`; empty when the group has none."""
    request = [ConsumerGroupTopicPartitions(group)]
    try:
        result = admin.list_consumer_group_offsets(request)[group].result(30)
    except KafkaException as exc:
        if exc.args[0].code() == KafkaError.GROUP_ID_NOT_FOUND:
            return {}
        raise
    return {
        (tp.topic, tp.partition): tp.offset
        for tp in result.topic_partitions or []
        if tp.offset >= 0
    }


def _wait_for_scrape(exporter: RunningExporter, predicate: Callable[[str], bool]) -> str:
    deadline = time.monotonic() + WAIT_TIMEOUT_SECONDS
    text = ""
    while time.monotonic() < deadline:
        text = metrics_text(exporter)
        if predicate(text):
            return text
        time.sleep(1.0)
    raise AssertionError("the scrape never reached the expected state")


def _groups(exporter: RunningExporter) -> set[str]:
    return {group for group, _, _ in state_keys(exporter)}


@pytest.mark.timeout(120)
def test_the_exporter_never_commits_offsets(tmp_path: Path, admin: AdminClient, topic: str) -> None:
    produce_records(topic, 3)
    app_group = commit_offset(topic, prefix="guarantee-app")
    app_offsets_before = _committed_offsets(admin, app_group)
    monitoring_group_id = unique("guarantee-monitor")

    with running_exporter(
        tmp_path, monitoring_group_id, group_allowlist=(re.compile(re.escape(app_group)),)
    ) as exporter:
        wait_for_groups(exporter, {app_group})
        time.sleep(3 * COLLECTION_INTERVAL_SECONDS)  # a few more full cycles

    assert _committed_offsets(admin, monitoring_group_id) == {}
    assert _committed_offsets(admin, app_group) == app_offsets_before == {(topic, 0): 1}


@pytest.mark.timeout(180)
def test_capacity_rejects_new_keys_until_room_frees_and_denylisted_groups_never_export(
    tmp_path: Path, admin: AdminClient, topic: str
) -> None:
    produce_records(topic, 5)
    prefix = unique("capacity")
    first, second = (commit_offset(topic, prefix=f"{prefix}-in") for _ in range(2))
    denied = commit_offset(topic, prefix=f"{prefix}-deny")

    with running_exporter(
        tmp_path,
        unique("capacity-monitor"),
        group_allowlist=(re.compile(rf"{re.escape(prefix)}-.*"),),
        group_denylist=(re.compile(rf"{re.escape(prefix)}-deny-.*"),),
        max_group_partitions=2,
    ) as exporter:
        # The denylisted group is filtered before the store, so it never takes a slot.
        assert {group for group, _, _ in wait_for_groups(exporter, {first, second})} == {
            first,
            second,
        }
        text = metrics_text(exporter)
        assert metric_value(text, _EXCEEDED) == 1.0
        assert metric_value(text, _REJECTED) == 0.0

        third = commit_offset(topic, prefix=f"{prefix}-in")
        _wait_for_scrape(exporter, lambda text: metric_value(text, _REJECTED) >= 1.0)
        time.sleep(2 * COLLECTION_INTERVAL_SECONDS)
        assert _groups(exporter) == {first, second}  # rejected, never evicting a held key

        for future in admin.delete_consumer_groups([first]).values():
            future.result(30)
        _wait_for_scrape(exporter, lambda _: first not in _groups(exporter))
        assert third not in _groups(exporter)  # room alone does not admit it

        commit_as(third, topic)  # its next commit is admitted
        keys = wait_for_groups(exporter, {third})
        assert {group for group, _, _ in keys} == {second, third}
        assert metric_value(metrics_text(exporter), _EXCEEDED) == 1.0
        assert denied not in _groups(exporter)
