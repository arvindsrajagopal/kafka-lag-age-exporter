"""Scale matrix on the 3-broker bench3 env (`make itest-env ENV=bench3`): a ramp over
BENCH_SCALES finds each profile's maximum, the full phase runs there. Results go to
`.bench/matrix.json`; only the hard invariants are asserted, after results are written."""

from __future__ import annotations

import dataclasses
import json
import os
import re
import threading
import time
import tracemalloc
from collections.abc import Iterator
from contextlib import ExitStack, contextmanager
from typing import Any

import bench_measure as bm
import pytest
import scale_harness as harness
from confluent_kafka import Consumer, KafkaError, TopicPartition
from confluent_kafka.admin import AdminClient

from backlog_drain_exporter import __main__ as main_module
from backlog_drain_exporter import cycle

pytestmark = pytest.mark.integration

OUT = bm.ROOT / ".bench" / "matrix.json"
BOOTSTRAP = "localhost:39092,localhost:39093,localhost:39094"
SCALES = [int(s) for s in os.environ.get("BENCH_SCALES", "5000").split(",")]
# (group-partitions per topic-partition, partitions per group): the two scale profiles, plus
# multi-partition groups so group count varies independently of group-partition count.
PROFILES = {"worst_case": (1, 1), "typical_mix": (4, 1), "multi_partition_groups": (4, 10)}
BATCH_SIZES = (1000, 5000, 20000)
IN_FLIGHT = (1, 4, 8)
SWEEP_CYCLES = 3
UNTRACED_CYCLES = 10  # timing, CPU and request rates (tracemalloc would distort them)
TRACED_CYCLES = 20  # memory flatness
COMMIT_RATES: tuple[float | None, ...] = (100.0, 1000.0, None)  # None: as fast as possible
COMMIT_LOAD_CYCLES = 4  # per rate, for timing
COMMIT_LOAD_TRACED_CYCLES = 8  # per rate, for memory (flat regardless of commit rate)
BROKERS = 3
BOOTSTRAP_DEADLINE_SECONDS = 1800.0
SETTLE_DEADLINE_SECONDS = 600.0
PAUSED_BROKER = "bench2"
# Below KRaft's broker session timeout (9 s), so this is latency, not a leader move.
PAUSE_SECONDS = 5.0
RECOVERY_CYCLES = 10
DEADLINE_SLACK_SECONDS = 0.5  # per-key evaluation and scheduling around the phase deadlines
MEMORY_GROWTH_TOLERANCE = 0.05  # traced growth allowed within a window ...
MEMORY_GROWTH_BYTES = 2**20  # ... unless also under 1 MiB (traced base is post-start only)
TIMEOUT_SECONDS = int(os.environ.get("BENCH_TIMEOUT_SECONDS", "21600"))


class CapacityLimitError(Exception):
    """The cluster could not host this scale: env-up, topic creation or seeding failed."""


class InvalidRunError(Exception):
    """A broker left the cluster mid-step (e.g. out of memory): the step's numbers describe a
    degraded cluster, so the run is reported invalid instead of recorded."""


def _require_all_brokers(label: str) -> None:
    alive = bm.live_brokers(BOOTSTRAP)
    if alive < BROKERS:
        raise InvalidRunError(f"{label}: only {alive} of {BROKERS} brokers alive")


@contextmanager
def _seeded_cluster(profile: str, scale: int) -> Iterator[tuple[str, harness.SeededSet, float]]:
    """A fresh cluster seeded for `profile` at `scale`. Only failures up to here count as the
    machine's capacity limit; anything later (bootstrap, cycles) is an exporter finding."""
    ratio, per_group = PROFILES[profile]
    started = time.monotonic()
    with ExitStack() as stack:
        try:
            bm.make("env-down", ENV=bm.ENV)
            bm.make("env-up", ENV=bm.ENV)
            _require_all_brokers(f"{profile}@{scale} start")
            admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
            prefix = harness.unique(profile)
            seeded = stack.enter_context(
                harness.seeded_group_partitions(
                    admin, BOOTSTRAP, prefix, scale, scale // ratio, per_group
                )
            )
        except InvalidRunError:
            raise
        except Exception as exc:
            raise CapacityLimitError(repr(exc)[:500]) from exc
        yield prefix, seeded, time.monotonic() - started


@contextmanager
def _pipeline(prefix: str, stats: bm.BrokerStats) -> Iterator[cycle.CycleContext]:
    settings = harness.settings(group_allowlist=(re.compile(rf"^{re.escape(prefix)}-group-\d+$"),))
    overrides = {"statistics.interval.ms": 500, "stats_cb": stats}
    with harness.running_pipeline(settings, BOOTSTRAP, **overrides) as ctx:
        yield ctx


def _bootstrap_and_settle(ctx: cycle.CycleContext, scale: int) -> tuple[float, int]:
    started = time.monotonic()
    harness.run_until(ctx, lambda r: r.bootstrap_complete, BOOTSTRAP_DEADLINE_SECONDS)
    replay_s = time.monotonic() - started
    result = harness.run_until(
        ctx,
        lambda r: (
            len(r.business.keys) == scale
            and all(k.raw_backlog is not None for k in r.business.keys.values())
        ),
        SETTLE_DEADLINE_SECONDS,
    )
    return replay_s, len(result.business.keys)


def _offsets_payload() -> dict[str, Any]:
    """Records and key+value payload bytes in `__consumer_offsets` (on-disk size is not
    readable through the Python client; the owner-approved proxy)."""
    consumer = Consumer(
        {
            "bootstrap.servers": BOOTSTRAP,
            "group.id": harness.unique("bench-bytes"),
            "enable.partition.eof": True,
            "enable.auto.commit": False,
        }
    )
    try:
        meta = consumer.list_topics("__consumer_offsets", timeout=30).topics["__consumer_offsets"]
        consumer.assign([TopicPartition("__consumer_offsets", p, 0) for p in meta.partitions])
        remaining, records, payload = set(meta.partitions), 0, 0
        deadline = time.monotonic() + 600
        while remaining and time.monotonic() < deadline:
            for msg in consumer.consume(1000, timeout=1.0):
                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        remaining.discard(msg.partition())
                    continue
                records += 1
                payload += len(msg.key() or b"") + len(msg.value() or b"")
        return {"records": records, "payload_bytes": payload, "complete": not remaining}
    finally:
        consumer.close()


def _sweep(
    ctx: cycle.CycleContext, stats: bm.BrokerStats, violations: list[str], label: str
) -> list[dict[str, Any]]:
    """Watermark SLA: every batch size x in-flight combination on the same seeded set.
    `run_cycle` re-reads `ctx.settings` every cycle, so swapping it varies only the batching."""
    default = ctx.settings
    rows = []
    for batch_size in BATCH_SIZES:
        for in_flight in IN_FLIGHT:
            ctx.settings = dataclasses.replace(
                default, watermark_batch_size=batch_size, max_watermark_batches_in_flight=in_flight
            )
            cycle.run_cycle(ctx)  # warm-up for this combination, not measured
            bm.refresh_stats(ctx.admin)
            list_offsets, metadata = stats.counts("ListOffsets"), stats.counts("Metadata")
            deadline_hits = ctx.watermark_state.deadline_exceeded_total
            samples = [bm.one_cycle(ctx)[1] for _ in range(SWEEP_CYCLES)]
            bm.refresh_stats(ctx.admin)
            peak = max(s["in_flight_max"] for s in samples)
            if peak > in_flight:
                violations.append(f"{label} b={batch_size} f={in_flight}: {peak} in flight")
            hits = ctx.watermark_state.deadline_exceeded_total - deadline_hits
            rows.append(
                {
                    "batch_size": batch_size,
                    "in_flight": in_flight,
                    "watermark_phase_s": bm.spread(samples, "watermark_phase_s"),
                    "deadline_hits": hits,
                    "within_deadline": hits == 0
                    and all(s["watermark_errors"] == 0 for s in samples),
                    "in_flight_peak": peak,
                    # Per scale step, so these trend against group-partition count.
                    "barrier_s": bm.spread(samples, "barrier_s"),
                    "pair_skew_s": bm.spread(samples, "pair_skew_s"),
                    "cpu_s_per_cycle": bm.spread(samples, "cpu_s"),
                    "stale_or_unavailable_max": bm.untrusted_max(samples),
                    # Includes the barrier's own 2 calls (earliest, latest) per broker per cycle.
                    "list_offsets_per_cycle_by_broker": bm.rate(
                        stats.counts("ListOffsets"), list_offsets, SWEEP_CYCLES
                    ),
                    "metadata_per_cycle_by_broker": bm.rate(
                        stats.counts("Metadata"), metadata, SWEEP_CYCLES
                    ),
                }
            )
    ctx.settings = default
    return rows


def _traced_growth(
    ctx: cycle.CycleContext, cycles: int, violations: list[str], label: str
) -> dict[str, float]:
    """Traced memory over `cycles` interval-spaced cycles must stay flat."""
    traced: list[int] = []
    tracemalloc.start()
    try:
        bm.interval_cycles(ctx, cycles, lambda: traced.append(tracemalloc.get_traced_memory()[0]))
    finally:
        tracemalloc.stop()
    settled, final = traced[len(traced) // 3], traced[-1]  # skip warm-up allocations
    growth = (final - settled) / settled if settled else 0.0
    if final - settled > MEMORY_GROWTH_BYTES and growth > MEMORY_GROWTH_TOLERANCE:
        violations.append(
            f"{label}: traced memory grew {growth:.1%} ({(final - settled) / 2**20:.1f} MiB)"
        )
    return {
        "settled_mb": round(settled / 2**20, 2),
        "final_mb": round(final / 2**20, 2),
        "growth": round(growth, 4),
    }


def _over_time(
    ctx: cycle.CycleContext, stats: bm.BrokerStats, violations: list[str], label: str
) -> dict[str, Any]:
    """Untraced window for timing/CPU/request rates, then a traced window for memory."""
    bm.refresh_stats(ctx.admin)
    list_offsets, metadata = stats.counts("ListOffsets"), stats.counts("Metadata")
    started = time.monotonic()
    samples = bm.interval_cycles(ctx, UNTRACED_CYCLES)
    bm.refresh_stats(ctx.admin)
    minutes = (time.monotonic() - started) / 60
    return {
        "cycles": UNTRACED_CYCLES,
        "final_states": samples[-1]["states"],
        "cycle_s": bm.spread(samples, "cycle_s"),
        "cpu_s_per_cycle": bm.spread(samples, "cpu_s"),
        "pair_skew_s": bm.spread(samples, "pair_skew_s"),
        "stale_or_unavailable_max": bm.untrusted_max(samples),
        "list_offsets_per_minute_by_broker": bm.rate(
            stats.counts("ListOffsets"), list_offsets, minutes
        ),
        "metadata_per_minute_by_broker": bm.rate(stats.counts("Metadata"), metadata, minutes),
        "traced_memory": _traced_growth(ctx, TRACED_CYCLES, violations, label),
    }


def _commit_load(
    ctx: cycle.CycleContext,
    seeded: harness.SeededSet,
    per_second: float | None,
    violations: list[str],
    label: str,
) -> dict[str, Any]:
    """`__consumer_offsets` commit throughput: barrier catch-up and stale counts under
    load, and memory flat regardless of commit rate."""
    load = bm.CommitLoad(BOOTSTRAP, seeded.group_ids, seeded.target, per_second)
    load.start()
    try:
        samples = bm.interval_cycles(ctx, COMMIT_LOAD_CYCLES)
        memory = _traced_growth(
            ctx, COMMIT_LOAD_TRACED_CYCLES, violations, f"{label} load={per_second}"
        )
    finally:
        load.stop.set()
        load.join()
    budget = ctx.settings.offsets_catchup_timeout_seconds + DEADLINE_SLACK_SECONDS
    if max(s["barrier_s"] for s in samples) > budget:
        violations.append(f"{label} load={per_second}: barrier over its budget")
    return {
        "target_per_second": per_second,
        "achieved_per_second": round(load.achieved_per_second(), 1),
        "barrier_s": bm.spread(samples, "barrier_s"),
        "catchup_lag_max": max(s["catchup_lag"] for s in samples),
        "fresh_partitions_min": min(s["fresh_partitions"] for s in samples),
        "stale_or_unavailable_max": bm.untrusted_max(samples),
        "traced_memory": memory,
    }


def _latency(ctx: cycle.CycleContext, violations: list[str], label: str) -> dict[str, Any]:
    """Under injected broker latency each phase stays within its deadline, the cycle
    within their sum, the in-flight bound holds, and the outcome degrades to partial."""
    settings = ctx.settings
    outcome: dict[str, Any] = {}

    def run_cycle() -> None:
        outcome["result"], outcome["sample"] = bm.one_cycle(ctx)

    bm.make("env-pause", ENV=bm.ENV, SERVICE=PAUSED_BROKER)  # before the cycle, not by timer
    worker = threading.Thread(target=run_cycle)
    try:
        worker.start()
        time.sleep(PAUSE_SECONDS)
    finally:
        bm.make("env-unpause", ENV=bm.ENV, SERVICE=PAUSED_BROKER)
        worker.join()
    result, sample = outcome["result"], outcome["sample"]
    checks = {
        "barrier_s": settings.offsets_catchup_timeout_seconds,
        "watermark_phase_s": settings.watermark_collection_deadline_seconds,
        "cycle_s": settings.offsets_catchup_timeout_seconds
        + settings.watermark_collection_deadline_seconds,
    }
    for field, limit in checks.items():
        if sample[field] > limit + DEADLINE_SLACK_SECONDS:
            violations.append(f"{label}: {field} {sample[field]:.2f}s > {limit}s under latency")
    if sample["in_flight_max"] > settings.max_watermark_batches_in_flight:
        violations.append(f"{label}: {sample['in_flight_max']} in flight under latency")
    if result.outcome is not cycle.CycleOutcome.PARTIAL:
        violations.append(f"{label}: outcome {result.outcome.value} under latency, not partial")
    recovery = next(
        (
            n
            for n in range(1, RECOVERY_CYCLES + 1)
            if cycle.run_cycle(ctx).outcome is cycle.CycleOutcome.SUCCESS
        ),
        None,
    )
    return {
        "paused_broker": PAUSED_BROKER,
        "pause_s": PAUSE_SECONDS,
        **{k: round(sample[k], 3) for k in checks},
        "outcome": sample["outcome"],
        "states": sample["states"],
        "cycles_to_success_after": recovery,
    }


def _ramp_step(profile: str, scale: int, violations: list[str]) -> dict[str, Any]:
    label = f"{profile}@{scale}"
    with _seeded_cluster(profile, scale) as (prefix, seeded, setup_s):
        payload = _offsets_payload()
        stats = bm.BrokerStats()
        with _pipeline(prefix, stats) as ctx:
            replay_s, live_keys = _bootstrap_and_settle(ctx, scale)
            sweep = _sweep(ctx, stats, violations, label)
        _require_all_brokers(label)
    return {
        "group_partitions": scale,
        "groups": len(seeded.group_ids),
        "topic_partitions": scale // PROFILES[profile][0],
        "setup_and_seed_s": round(setup_s, 1),
        "bootstrap": {
            "replay_s": round(replay_s, 2),
            "live_keys": live_keys,
            "offsets_topic": payload,
        },
        "watermark_sweep": sweep,
    }


def _full_phase(profile: str, scale: int, violations: list[str]) -> dict[str, Any]:
    label = f"{profile}@{scale} full"
    with _seeded_cluster(profile, scale) as (prefix, seeded, _setup_s):
        stats = bm.BrokerStats()
        with _pipeline(prefix, stats) as ctx:
            _bootstrap_and_settle(ctx, scale)
            over_time = _over_time(ctx, stats, violations, label)
            commit_load = [
                _commit_load(ctx, seeded, rate, violations, label) for rate in COMMIT_RATES
            ]
            publisher = main_module.build_publisher(ctx.settings)
            publisher.publish(cycle.run_cycle(ctx))
            scrape_s = harness.scrape_duration_seconds(ctx, publisher)
            _require_all_brokers(f"{label} before latency")  # a pause is not a lost broker
            latency = _latency(ctx, violations, label)
        _require_all_brokers(label)
    return {
        "group_partitions": scale,
        "over_time": over_time,
        "commit_load": commit_load,
        "scrape_s": round(scrape_s, 3),
        "latency_injection": latency,
        # Process-lifetime peak (includes seeding and earlier steps), not per-step memory.
        "process_peak_rss_mb": round(harness.peak_rss_mb(), 1),
    }


def _effective_settings() -> dict[str, Any]:
    s = harness.settings()
    fields = (
        "collection_interval_seconds",
        "offsets_catchup_timeout_seconds",
        "watermark_request_timeout_ms",
        "watermark_collection_deadline_seconds",
        "watermark_batch_size",
        "max_watermark_batches_in_flight",
        "max_pair_skew_seconds",
    )
    return {f: getattr(s, f) for f in fields}


def _write(results: dict[str, Any]) -> None:
    OUT.parent.mkdir(exist_ok=True)
    OUT.write_text(json.dumps(results, indent=2, sort_keys=True))


@pytest.mark.timeout(TIMEOUT_SECONDS)
def test_scale_matrix() -> None:
    """Ramp each profile through BENCH_SCALES, then run the full phase at its maximum."""
    results: dict[str, Any] = {
        "scales_requested": SCALES,
        "settings": _effective_settings(),
        "profiles": {},
    }
    violations: list[str] = []
    try:
        # An InvalidRunError (degraded cluster) propagates and fails the whole run; any other
        # error is an exporter finding for that profile, recorded so the next profile still runs.
        for profile in PROFILES:
            entry: dict[str, Any] = {"ramp": [], "full": None}
            results["profiles"][profile] = entry
            maximum = None
            try:
                for scale in SCALES:
                    try:
                        entry["ramp"].append(_ramp_step(profile, scale, violations))
                        maximum = scale
                    except CapacityLimitError as exc:
                        entry["ramp"].append(
                            {"group_partitions": scale, "capacity_limit": str(exc)}
                        )
                        break
                    finally:
                        _write(results)
                if maximum is None:
                    violations.append(f"{profile}: no scale step completed")
                    continue
                entry["full"] = _full_phase(profile, maximum, violations)
            except InvalidRunError:
                raise
            except Exception as exc:
                entry["error"] = repr(exc)[:500]
                violations.append(f"{profile}: {entry['error']}")
            finally:
                _write(results)
    finally:
        _write(results)
        bm.make("env-down", ENV=bm.ENV)
    assert not violations, "scale invariants violated:\n" + "\n".join(violations)
