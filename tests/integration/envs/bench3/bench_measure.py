"""Measurement helpers for the bench3 scale matrix: per-cycle samples, percentiles, librdkafka
per-broker request counters, a test-side commit-load generator, and make-driven fault injection.
"""

from __future__ import annotations

import json
import resource
import subprocess
import threading
import time
from collections import Counter
from collections.abc import Callable
from pathlib import Path
from typing import Any

from confluent_kafka import Consumer, TopicPartition
from confluent_kafka.admin import AdminClient

from backlog_drain_exporter import cycle

ROOT = Path(__file__).resolve().parents[4]
ENV = "bench3"


def make(target: str, **variables: str) -> None:
    """Cluster lifecycle and fault injection only through make targets."""
    args = [f"{k}={v}" for k, v in variables.items()]
    subprocess.run(["make", "-s", target, *args], cwd=ROOT, check=True)  # noqa: S603, S607


class BrokerStats:
    """Latest librdkafka statistics: cumulative request counts per broker node id."""

    def __init__(self) -> None:
        self.requests: dict[int, dict[str, int]] = {}

    def __call__(self, raw: str) -> None:
        brokers = json.loads(raw).get("brokers", {}).values()
        self.requests = {b["nodeid"]: dict(b.get("req", {})) for b in brokers if b["nodeid"] >= 0}

    def counts(self, api: str) -> dict[int, int]:
        return {node: req.get(api, 0) for node, req in sorted(self.requests.items())}


def refresh_stats(admin: AdminClient) -> None:
    """Statistics are delivered through `poll()`; wait past one 500 ms emission."""
    deadline = time.monotonic() + 1.2
    while time.monotonic() < deadline:
        admin.poll(0.1)


def rate(after: dict[int, int], before: dict[int, int], per: float) -> dict[str, float]:
    return {str(n): round((after[n] - before.get(n, 0)) / per, 2) for n in after}


def cpu_seconds() -> float:
    usage = resource.getrusage(resource.RUSAGE_SELF)
    return usage.ru_utime + usage.ru_stime


def one_cycle(ctx: cycle.CycleContext) -> tuple[cycle.CycleResult, dict[str, Any]]:
    """One real cycle with its timings. `barrier_s` is the cycle minus its watermark phase, an
    upper bound on the barrier (it also holds per-key evaluation, milliseconds at this scale)."""
    phase_before = ctx.watermark_state.phase_duration.sum
    watermark_errors = ctx.cycle_state.errors_snapshot()["watermark"]
    cpu_before, started = cpu_seconds(), time.monotonic()
    result = cycle.run_cycle(ctx)
    cycle_s = time.monotonic() - started
    watermark_s = ctx.watermark_state.phase_duration.sum - phase_before
    return result, {
        "cycle_s": cycle_s,
        "barrier_s": cycle_s - watermark_s,
        "watermark_phase_s": watermark_s,
        "watermark_errors": ctx.cycle_state.errors_snapshot()["watermark"] - watermark_errors,
        "in_flight_max": ctx.watermark_state.batches_in_flight_max,
        "catchup_lag": ctx.barrier_state.last_max_catchup_lag,
        "fresh_partitions": ctx.barrier_state.last_partitions_fresh,
        "cpu_s": cpu_seconds() - cpu_before,
        "pair_skew_s": ctx.cycle_state.max_pair_skew_seconds,
        "outcome": result.outcome.value,
        "states": dict(Counter(k.state.value for k in result.business.keys.values())),
    }


def untrusted_max(samples: list[dict[str, Any]]) -> int:
    """Most stale-or-unavailable keys seen in any one cycle of `samples`."""
    return max(s["states"].get("stale", 0) + s["states"].get("unavailable", 0) for s in samples)


def spread(samples: list[dict[str, Any]], field: str) -> dict[str, float]:
    """p50 and max; with this few samples per window, max is the reported p99 upper bound."""
    values = sorted(s[field] for s in samples)
    return {"p50": round(values[len(values) // 2], 4), "max": round(values[-1], 4)}


def interval_cycles(
    ctx: cycle.CycleContext, count: int, on_cycle: Callable[[], None] | None = None
) -> list[dict[str, Any]]:
    """`count` cycles at the configured interval (the per-key sample ring is sized for it, so
    only this spacing forms the 60 s rate baseline)."""
    samples = []
    for _ in range(count):
        sample = one_cycle(ctx)[1]
        samples.append(sample)
        if on_cycle is not None:
            on_cycle()
        time.sleep(max(0.0, ctx.settings.collection_interval_seconds - sample["cycle_s"]))
    return samples


class CommitLoad:
    """Commit load the way applications create it: COMMITTERS plain consumers, each bound to one
    already-seeded group, re-committing that group's offsets (offset 0) with `Consumer.commit`,
    so `__consumer_offsets` receives commit records while every key's value stays the same.
    `target_per_second=None` commits as fast as the brokers accept. Test-side load on synthetic
    groups only: the exporter itself never commits."""

    COMMITTERS = 20

    def __init__(
        self,
        bootstrap_servers: str,
        group_ids: list[str],
        target: Callable[[int], list[TopicPartition]],
        target_per_second: float | None,
    ) -> None:
        self.bootstrap_servers, self.group_ids, self.target = bootstrap_servers, group_ids, target
        self.interval = None if target_per_second is None else self.COMMITTERS / target_per_second
        self.stop = threading.Event()
        self._counts = [0] * self.COMMITTERS
        self._threads = [
            threading.Thread(target=self._commit, args=(i,), daemon=True)
            for i in range(min(self.COMMITTERS, len(group_ids)))
        ]
        self._started = 0.0
        self.elapsed = 0.0

    def _commit(self, i: int) -> None:
        consumer = Consumer(
            {
                "bootstrap.servers": self.bootstrap_servers,
                "group.id": self.group_ids[i],
                "enable.auto.commit": False,
            }
        )
        offsets = self.target(i)
        try:
            while not self.stop.is_set():
                tick = time.monotonic()
                consumer.commit(offsets=offsets, asynchronous=False)
                self._counts[i] += 1
                if self.interval is not None:
                    time.sleep(max(0.0, self.interval - (time.monotonic() - tick)))
        finally:
            consumer.close()

    def start(self) -> None:
        self._started = time.monotonic()
        for thread in self._threads:
            thread.start()

    def join(self) -> None:
        for thread in self._threads:
            thread.join()
        self.elapsed = time.monotonic() - self._started

    def achieved_per_second(self) -> float:
        return sum(self._counts) / self.elapsed if self.elapsed else 0.0


def live_brokers(bootstrap_servers: str) -> int:
    """Brokers currently in the cluster, asked of Kafka itself (no Docker access)."""
    admin = AdminClient({"bootstrap.servers": bootstrap_servers})
    return len(admin.list_topics(timeout=30).brokers)
