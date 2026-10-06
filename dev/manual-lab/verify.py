"""Checks the running lab against live Prometheus and Grafana data: the two exporter shards
(README "Scaling and tuning") and every query of the shipped dashboard, as the lab loads it tuned
to its collection interval (grafana/backlog-drain-lab.json). Run through
`./lab verify` once the lab is up and ready; exits non-zero on any failed check.

`--expect-shard-down b` checks the dashboard's view while shard b is stopped instead."""

from __future__ import annotations

import json
import re
import sys
import time
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any

LAB = Path(__file__).resolve().parent
PROMETHEUS = "http://127.0.0.1:19090"
RANGE_SECONDS = 900  # the dashboard time range the over-time panels are checked across
TOP = 20  # deploy/grafana/gen_dashboard.py's top-N per chart
GRAFANA = "http://127.0.0.1:13000"
LAB_DASHBOARD = LAB / "grafana" / "backlog-drain-lab.json"
SHARDS = {"a": "exporter-a:9443", "b": "exporter-b:9443"}  # Prometheus `instance` labels
# Panels that must show data in a healthy, loaded lab; the others may be legitimately empty
# (no errors, nothing untrusted, not enough history yet for a 5-minute p95).
MAY_BE_EMPTY = {
    "Collection errors (recent window)",
    "Untrusted partitions: which and why (first 100)",
    "Cycle and watermark phase duration (p95)",
}
failures: list[str] = []


def check(ok: bool, what: str) -> None:
    print(f"  {'ok  ' if ok else 'FAIL'} {what}")
    if not ok:
        failures.append(what)


def get_json(url: str) -> Any:
    with urllib.request.urlopen(url, timeout=10) as response:  # noqa: S310 - fixed local URLs
        return json.load(response)


def query(expr: str, endpoint: str = "query", **params: float) -> list[dict[str, Any]]:
    url = f"{PROMETHEUS}/api/v1/{endpoint}?{urllib.parse.urlencode({'query': expr, **params})}"
    body = get_json(url)
    if body.get("status") != "success":
        raise RuntimeError(f"{body.get('errorType')}: {body.get('error')}")
    result: list[dict[str, Any]] = body["data"]["result"]
    return result


def by_instance(expr: str) -> dict[str, float]:
    return {r["metric"]["instance"]: float(r["value"][1]) for r in query(expr)}


def allowlists() -> dict[str, set[str]]:
    """Each shard's GROUP_ALLOWLIST, read from docker-compose.yml so the check cannot drift."""
    text = (LAB / "docker-compose.yml").read_text()
    found = re.findall(r"^  exporter-([ab]):.*?GROUP_ALLOWLIST: ([^\n]+)", text, re.M | re.S)
    return {shard: set(groups.split(",")) for shard, groups in found}


def data_set() -> tuple[set[str], dict[str, int]]:
    """Groups from groups.txt and each group's partition count from topics.txt."""
    partitions = {}
    for line in (LAB / "topics.txt").read_text().splitlines():
        if line.strip() and not line.startswith("#"):
            topic, count, _rate = line.split()
            partitions[topic] = int(count)
    per_group = {}
    for line in (LAB / "groups.txt").read_text().splitlines():
        if line.strip() and not line.startswith("#"):
            group, topics = line.split()
            per_group[group] = sum(partitions[t] for t in topics.split(","))
    return set(per_group), per_group


def check_shards(down: str | None) -> None:
    print("Shards")
    lists = allowlists()
    groups, group_partitions = data_set()
    check(set(lists) == set(SHARDS), f"docker-compose.yml defines shards {sorted(SHARDS)}")
    check(not (lists.get("a", set()) & lists.get("b", set())), "allowlists are disjoint")
    check(set().union(*lists.values()) == groups, "allowlists together cover every lab group")
    ready = by_instance("kafka_backlog_drain_exporter_ready")
    up = by_instance('up{job="backlog-drain-exporter"}')
    for shard, instance in SHARDS.items():
        if shard == down:
            check(up.get(instance) == 0.0, f"shard {shard} is down, as expected")
            continue
        check(ready.get(instance) == 1.0, f"shard {shard} is ready")
    live = {s: i for s, i in SHARDS.items() if s != down}
    served = query("count by (instance, consumer_group) (kafka_backlog_drain_state)")
    seen: dict[str, set[str]] = {i: set() for i in live.values()}
    for series in served:
        seen.setdefault(series["metric"]["instance"], set()).add(series["metric"]["consumer_group"])
    for shard, instance in live.items():
        check(
            seen.get(instance) == lists[shard],
            f"shard {shard} reports exactly its allowlisted groups {sorted(lists[shard])}",
        )
    duplicated = query(
        "count by (cluster, consumer_group, topic, partition) (kafka_backlog_drain_state) > 1"
    )
    check(not duplicated, "no state series is published by both shards")
    monitored = by_instance("kafka_backlog_drain_exporter_group_partitions_monitored")
    for shard, instance in live.items():
        expected = sum(group_partitions[g] for g in lists[shard])
        check(
            monitored.get(instance) == expected,
            f"shard {shard} monitors {expected} group-partitions (data set)",
        )
    if down is None:
        total = query("count(kafka_backlog_drain_state)")
        check(
            bool(total) and float(total[0]["value"][1]) == sum(group_partitions.values()),
            f"all {sum(group_partitions.values())} group-partitions have a state series",
        )


def panels(dashboard: dict[str, Any]) -> list[dict[str, Any]]:
    found = []
    for panel in dashboard["panels"]:
        found.append(panel)
        found.extend(panel.get("panels", []))
    return found


def check_stable_top(title: str, expr: str) -> None:
    """Drawn as Grafana does (a 1 m step over the range), a top-N panel must show the same N keys
    throughout: a top-N re-picked at every step shows more, each with a broken line. A key whose
    lag age turns "at least" continues as a second, dashed series, so keys are counted without
    the `bound` label."""
    end = time.time()
    try:
        result = query(expr, "query_range", start=end - RANGE_SECONDS, end=end, step=60)
    except (RuntimeError, OSError) as error:
        check(False, f"{title}: range query runs ({error})")
        return
    window = f"{RANGE_SECONDS // 60} min"
    keys = {tuple(sorted((k, v) for k, v in r["metric"].items() if k != "bound")) for r in result}
    check(len(keys) <= TOP, f"{title}: the same top {TOP} over {window} ({len(keys)} keys)")


def check_dashboard(down: str | None) -> None:
    print("Shipped dashboard (tuned lab copy) against live data")
    dashboard = json.loads(LAB_DASHBOARD.read_text())
    match = urllib.parse.urlencode({"match[]": "kafka_backlog_drain_exporter_ready"})
    instances = get_json(f"{PROMETHEUS}/api/v1/label/instance/values?{match}")
    check(
        set(SHARDS.values()) <= set(instances["data"]),
        "Exporter dropdown (label_values of ..._ready) lists both shards",
    )
    for panel in panels(dashboard):
        for target in panel.get("targets", []):
            expr = target.get("expr")
            if not expr:
                continue
            # "All" on every dropdown is `.*`; Grafana's $__rate_interval here is at least 1m;
            # $__range is the dashboard time range, checked here as the last RANGE_SECONDS.
            expr = re.sub(r"\$(instance|cluster|group|topic)\b", ".*", expr)
            expr = expr.replace("$__rate_interval", "1m").replace("$__interval", "1m")
            expr = expr.replace("$__range", f"{RANGE_SECONDS}s")
            if panel["type"] == "timeseries" and "topk(" in expr:
                check_stable_top(panel["title"], expr)
            try:
                result = query(expr)
            except (RuntimeError, OSError) as error:
                check(False, f"{panel['title']}: query runs ({error})")
                continue
            if panel["title"] in MAY_BE_EMPTY:
                print(f"  info {panel['title']}: {len(result)} series")
                continue
            check(bool(result), f"{panel['title']}: returns data ({len(result)} series)")
            value = float(result[0]["value"][1]) if result else None
            if panel["title"] == "Exporter":
                check(
                    value == (0.0 if down else 1.0),
                    f"Exporter status is {'Not ready' if down else 'Ready'} (worst instance)",
                )
            if panel["title"] == "Monitored" and "groups_monitored" in expr and not down:
                check(value == float(len(data_set()[0])), "Monitored groups = all lab groups")


def check_grafana() -> None:
    print("Grafana")
    shipped = json.loads(LAB_DASHBOARD.read_text())
    loaded = get_json(f"{GRAFANA}/api/dashboards/uid/{shipped['uid']}")
    check(
        loaded["dashboard"].get("panels") == shipped["panels"],
        "the tuned shipped dashboard is provisioned unmodified",
    )
    home = get_json(f"{GRAFANA}/api/dashboards/home")
    check(home["dashboard"].get("uid") == shipped["uid"], "it is the home dashboard")


def wait_for_warmup(timeout: float = 180.0) -> None:
    """A lagging key's lag age is withheld on its partition's first observation (warmup), so
    panels built on it can be empty for a cycle after a (re)start: wait that out first."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        warming = query('count(kafka_backlog_drain_state{state="warmup"})')
        if not warming:
            return
        print(f"  waiting: {int(float(warming[0]['value'][1]))} group-partitions still in warmup")
        time.sleep(10)
    check(False, f"warmup finished within {int(timeout)} s")


def main() -> int:
    down = sys.argv[2] if len(sys.argv) == 3 and sys.argv[1] == "--expect-shard-down" else None
    if down is not None and down not in SHARDS:
        print(f"unknown shard {down!r}; expected one of {sorted(SHARDS)}")
        return 2
    try:
        wait_for_warmup()
        check_shards(down)
        check_dashboard(down)
        check_grafana()
    except OSError as error:
        print(f"lab not reachable ({error}); is it up? ./lab up")
        return 2
    print("PASS" if not failures else f"FAIL: {len(failures)} check(s)")
    return 0 if not failures else 1


if __name__ == "__main__":
    sys.exit(main())
