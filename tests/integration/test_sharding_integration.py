"""Two exporter instances sharding one cluster, by group (both reading a shared topic) and by
topic (one group split across both) (README "Scaling and tuning").

Each instance has its own MONITORING_GROUP_ID and client.id and the same CLUSTER_NAME; together
they must publish every series exactly once.
"""

from __future__ import annotations

import http.client
import re
import time
from pathlib import Path

import pytest
from conftest import commit_as, commit_offset, produce_records, unique
from exporter_harness import RunningExporter, running_exporter, scrape

pytestmark = pytest.mark.integration

READY_TIMEOUT_SECONDS = 60.0
_STATE_LINE = re.compile(r"^kafka_backlog_drain_state\{([^}]*)\} 1\.0$", re.M)


def _ready(exporter: RunningExporter) -> bool:
    conn = http.client.HTTPConnection("127.0.0.1", exporter.probe_port, timeout=2.0)
    try:
        conn.request("GET", "/readyz")
        return conn.getresponse().status == 200
    except OSError:
        return False
    finally:
        conn.close()


def _state_keys(exporter: RunningExporter) -> set[tuple[str, str, str]]:
    """(group, topic, partition) of every published state series."""
    status, body = scrape(exporter.metrics_port, exporter.scrape_context())
    assert status == 200
    keys = set()
    for labels in _STATE_LINE.findall(body.decode()):
        values = dict(re.findall(r'(\w+)="([^"]*)"', labels))
        keys.add((values["consumer_group"], values["topic"], values["partition"]))
    return keys


def _wait_for_groups(
    exporter: RunningExporter, groups: set[str], timeout: float = READY_TIMEOUT_SECONDS
) -> set[tuple[str, str, str]]:
    deadline = time.monotonic() + timeout
    keys: set[tuple[str, str, str]] = set()
    while time.monotonic() < deadline:
        if _ready(exporter):
            keys = _state_keys(exporter)
            if groups <= {group for group, _, _ in keys}:
                return keys
        time.sleep(1.0)
    raise AssertionError(f"shard never reported {sorted(groups)}; saw {sorted(keys)}")


def test_two_shards_with_disjoint_group_allowlists_cover_every_group_once(
    tmp_path: Path, topic: str
) -> None:
    produce_records(topic, 5)
    shard = unique("shard")  # a per-run prefix keeps other tests' groups out of both shards
    groups_a = {commit_offset(topic, prefix=f"{shard}-a") for _ in range(2)}
    groups_b = {commit_offset(topic, prefix=f"{shard}-b") for _ in range(2)}

    with (
        running_exporter(
            tmp_path / "a",
            unique("monitor-a"),
            {"KAFKA_CLIENT_ID": unique("exporter-a")},
            group_allowlist=(re.compile(rf"{re.escape(shard)}-a-.*"),),
        ) as exporter_a,
        running_exporter(
            tmp_path / "b",
            unique("monitor-b"),
            {"KAFKA_CLIENT_ID": unique("exporter-b")},
            group_allowlist=(re.compile(rf"{re.escape(shard)}-b-.*"),),
        ) as exporter_b,
    ):
        keys_a = _wait_for_groups(exporter_a, groups_a)
        keys_b = _wait_for_groups(exporter_b, groups_b)

    assert {group for group, _, _ in keys_a} == groups_a  # only its own groups
    assert {group for group, _, _ in keys_b} == groups_b
    assert not keys_a & keys_b  # no series published by both
    assert {group for group, _, _ in keys_a | keys_b} == groups_a | groups_b
    assert {(t, p) for _, t, p in keys_a} == {(t, p) for _, t, p in keys_b} == {(topic, "0")}


def test_two_shards_with_disjoint_topic_allowlists_split_one_group_by_topic(
    tmp_path: Path, topic: str, second_topic: str
) -> None:
    """One group reads two topics; each shard publishes that group for its own topic only, so
    each (group, topic) aggregate stays whole on one shard."""
    produce_records(topic, 5)
    produce_records(second_topic, 5)
    group = commit_offset(topic, prefix=unique("split"))
    commit_as(group, second_topic)

    with (
        running_exporter(
            tmp_path / "a",
            unique("monitor-a"),
            {"KAFKA_CLIENT_ID": unique("exporter-a")},
            group_allowlist=(re.compile(re.escape(group)),),
            topic_allowlist=(re.compile(re.escape(topic)),),
        ) as exporter_a,
        running_exporter(
            tmp_path / "b",
            unique("monitor-b"),
            {"KAFKA_CLIENT_ID": unique("exporter-b")},
            group_allowlist=(re.compile(re.escape(group)),),
            topic_allowlist=(re.compile(re.escape(second_topic)),),
        ) as exporter_b,
    ):
        keys_a = _wait_for_groups(exporter_a, {group})
        keys_b = _wait_for_groups(exporter_b, {group})

    assert keys_a == {(group, topic, "0")}
    assert keys_b == {(group, second_topic, "0")}
