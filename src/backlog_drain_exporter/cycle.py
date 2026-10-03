"""Scheduler, cycle outcome, and snapshot publishing."""

from __future__ import annotations

import math
import threading
import time
from collections import Counter
from collections.abc import Callable
from dataclasses import dataclass, field
from enum import StrEnum

from confluent_kafka import Consumer
from confluent_kafka.admin import AdminClient

from backlog_drain_exporter.barrier import BarrierResult, BarrierState, run_barrier
from backlog_drain_exporter.clock import ClockReading
from backlog_drain_exporter.clock import now as clock_now
from backlog_drain_exporter.config import Settings
from backlog_drain_exporter.engine import (
    DrainResult,
    KeyCycleInputs,
    KeyDiagnostics,
    KeyState,
    TopicAggregate,
    aggregate_group_topic,
    evaluate_key_for_cycle,
)
from backlog_drain_exporter.state import StreamState
from backlog_drain_exporter.watermarks import (
    TopicPartitionKey,
    WatermarkCollectorState,
    WatermarkFailure,
    WatermarkPhaseConfig,
    WatermarkResult,
    WatermarkSuccess,
    collect_watermarks,
)

GroupTopicPartition = tuple[str, str, int]
GroupTopic = tuple[str, str]
_STALE = DrainResult(KeyState.STALE, None, None, False)  # No backlog, no drain time


class CycleOutcome(StrEnum):
    """Cycle outcome: how much of the cycle succeeded."""

    SUCCESS = "success"
    PARTIAL = "partial"
    FAILURE = "failure"


@dataclass(frozen=True)
class BusinessSnapshot:
    """One cycle's complete business data, swapped in atomically."""

    keys: dict[GroupTopicPartition, DrainResult]
    topics: dict[GroupTopic, TopicAggregate]
    diagnostics: dict[GroupTopicPartition, KeyDiagnostics] = field(default_factory=dict)


@dataclass(frozen=True)
class CycleResult:
    """One cycle's outcome, ready for `Publisher.publish`."""

    outcome: CycleOutcome
    business: BusinessSnapshot
    completed_at: float  # monotonic
    bootstrap_complete: bool
    emptied_group_topics: tuple[GroupTopic, ...]  # GC deletions this cycle emptied


@dataclass
class CycleState:
    """Cross-cycle bookkeeping cycle.py owns: classified errors, exporter health."""

    collection_errors_total: Counter[str] = field(default_factory=Counter)
    bootstrap_complete: bool = False
    max_pair_skew_seconds: float = 0.0  # reset each cycle by `_evaluate_keys`
    # Fixed at cycle completion over valid pairs, 0 when there are none
    max_committed_offset_age_seconds: float = 0.0
    max_watermark_age_seconds: float = 0.0
    groups_monitored: int = 0  # from `run_cycle`'s own locked snapshot scan
    group_partitions_monitored: int = 0
    topic_partitions_monitored: int = 0
    last_group_auth_errors_total: int = 0  # `run_cycle`'s own cross-cycle delta
    _errors_lock: threading.Lock = field(default_factory=threading.Lock, repr=False)

    def record_error(self, error_class: str) -> None:
        # `error_class="metrics_endpoint"` is recorded from the metrics-reload thread, a
        # second writer alongside the scheduler thread's cycle errors; the lock only protects
        # against a lost increment between them, not against `collect()`'s unsynchronized read.
        with self._errors_lock:
            self.collection_errors_total[error_class] += 1

    def errors_snapshot(self) -> Counter[str]:
        """A consistent copy of the error counters, safe against the metrics-reload writer."""
        with self._errors_lock:
            return Counter(self.collection_errors_total)


@dataclass
class CycleContext:
    """Everything one cycle needs; mirrors `offsets_stream.PollContext`'s grouping."""

    consumer: Consumer
    admin: AdminClient
    state: StreamState
    applied_position: dict[int, int]
    barrier_state: BarrierState
    watermark_state: WatermarkCollectorState
    cycle_state: CycleState
    settings: Settings


@dataclass(frozen=True)
class _KeyView:
    key: GroupTopicPartition
    coordinator_partition: int
    samples: tuple[tuple[int, float], ...]
    last_state: KeyState
    decode_error: bool
    previously_truncated: bool


@dataclass
class _KeyEvaluations:
    """Per-key evaluation results, the bookkeeping `_persist_and_aggregate` persists, and
    age inputs."""

    keys: dict[GroupTopicPartition, DrainResult] = field(default_factory=dict)
    last_states: dict[GroupTopicPartition, KeyState] = field(default_factory=dict)
    truncated_flags: dict[GroupTopicPartition, bool] = field(default_factory=dict)
    reset_events: list[GroupTopicPartition] = field(default_factory=list)
    diagnostics: dict[GroupTopicPartition, KeyDiagnostics] = field(default_factory=dict)
    oldest_valid_as_of: float = math.inf  # over valid pairs; inf with none
    oldest_watermark_at: float = math.inf


def _note_group_auth_errors(ctx: CycleContext, total: int) -> bool:
    """Whether `MONITORING_GROUP_ID` has ever hit a FindCoordinator auth failure (a missing
    Describe ACL). librdkafka reports this once per occurrence, not on every retry, so
    a genuinely new occurrence is counted here and the result stays `True` for every cycle from
    then on: nothing re-triggers FindCoordinator for an assign()-only consumer to self-heal from."""
    if total > ctx.cycle_state.last_group_auth_errors_total:
        ctx.cycle_state.record_error("auth")
        ctx.cycle_state.last_group_auth_errors_total = total
    return ctx.cycle_state.last_group_auth_errors_total > 0


def _watermark_error_class(reason: str) -> str:
    """Map a watermark failure reason to its `error_class` (auth/connectivity keep theirs)."""
    return reason if reason in ("auth", "connectivity") else "watermark"


def _classify_outcome(
    total_partitions: int,
    barrier: BarrierResult,
    watermarks: dict[TopicPartitionKey, WatermarkResult],
    group_auth_failed: bool,
) -> CycleOutcome:
    """Cycle outcome from the barrier and watermark phases; a missing Describe ACL on
    `MONITORING_GROUP_ID` fails every cycle."""
    if group_auth_failed:
        return CycleOutcome.FAILURE
    barrier_all_failed = total_partitions > 0 and not barrier.passed_partitions
    attempted = bool(watermarks)
    watermark_all_failed = attempted and not any(
        isinstance(r, WatermarkSuccess) for r in watermarks.values()
    )
    if barrier_all_failed or watermark_all_failed:
        return CycleOutcome.FAILURE
    watermark_failed = any(isinstance(r, WatermarkFailure) for r in watermarks.values())
    if barrier.timed_out_partitions or watermark_failed:
        return CycleOutcome.PARTIAL
    return CycleOutcome.SUCCESS


def _has_valid_result(business: BusinessSnapshot) -> bool:
    """Whether the snapshot has at least one published lag value: business metrics are available."""
    return any(result.raw_backlog is not None for result in business.keys.values())


def run_cycle(
    ctx: CycleContext,
    monotonic: Callable[[], float] = time.monotonic,
    now: Callable[[], ClockReading] = clock_now,
) -> CycleResult:
    """Run one collection cycle: barrier, watermarks, per-key evaluation, aggregation.
    Never raises: an unhandled exception is itself a complete failure."""
    settings = ctx.settings
    try:
        barrier = run_barrier(
            ctx.admin,
            ctx.state,
            ctx.applied_position,
            ctx.barrier_state,
            settings.offsets_catchup_timeout_seconds,
            monotonic,
        )
        ctx.cycle_state.bootstrap_complete = barrier.bootstrap_complete
        for _ in barrier.timed_out_partitions:
            ctx.cycle_state.record_error("offset_stream")
        with ctx.state.condition:
            views = [
                _KeyView(
                    (group, topic, partition),
                    gp.coordinator_partition,
                    tuple(gp.samples),
                    gp.last_state,
                    gp.decode_error,
                    gp.previously_truncated,
                )
                for (group, topic, partition), gp in ctx.state.snapshot()
            ]
        group_auth_error_seen = _note_group_auth_errors(ctx, ctx.state.group_auth_errors_total)
        # From this same locked scan, not a second O(keys) pass over state.py per scrape
        # (HealthCollector reads these fields directly).
        ctx.cycle_state.groups_monitored = len({v.key[0] for v in views})
        ctx.cycle_state.group_partitions_monitored = len(views)
        ctx.cycle_state.topic_partitions_monitored = len({(v.key[1], v.key[2]) for v in views})
        # Stale without evaluation are barrier-timed-out and decode-error keys, and a
        # key with no fresh cut (admitted by the poll thread after its partition's cut).
        timed_out = barrier.timed_out_partitions
        live: list[_KeyView] = []
        stale: list[_KeyView] = []
        for view in views:
            fresh = view.coordinator_partition not in timed_out and view.samples
            (live if fresh and not view.decode_error else stale).append(view)
        needed = {(v.key[1], v.key[2]) for v in live}
        phase_config = WatermarkPhaseConfig.from_settings(settings)
        watermarks = collect_watermarks(
            ctx.admin, needed, phase_config, ctx.watermark_state, monotonic, now
        )
        unknown = {
            tp
            for tp, r in watermarks.items()
            if isinstance(r, WatermarkFailure) and r.reason == "unknown_topic"
        }
        answered = {tp for tp, r in watermarks.items() if isinstance(r, WatermarkSuccess)}
        for r in watermarks.values():
            if isinstance(r, WatermarkFailure):
                ctx.cycle_state.record_error(_watermark_error_class(r.reason))
        total = len(ctx.applied_position)
        outcome = _classify_outcome(total, barrier, watermarks, group_auth_error_seen)
        evaluation = _evaluate_keys(
            stale, live, ctx.barrier_state, watermarks, ctx.cycle_state, settings
        )
        business, emptied = _persist_and_aggregate(ctx, evaluation, outcome, unknown, answered)
        completed_at = monotonic()
        _record_ages(ctx.cycle_state, evaluation, completed_at)
        return CycleResult(
            outcome=outcome,
            business=business,
            completed_at=completed_at,
            bootstrap_complete=barrier.bootstrap_complete,
            emptied_group_topics=tuple(emptied),
        )
    except Exception:
        # Empty-values rule: a cycle that raised evaluated no valid pairs, so these must not
        # keep exporting whatever an earlier cycle last computed.
        ctx.cycle_state.max_pair_skew_seconds = 0.0
        ctx.cycle_state.max_committed_offset_age_seconds = 0.0
        ctx.cycle_state.max_watermark_age_seconds = 0.0
        try:  # No key has a fresh evaluation, so every known key is `stale`
            with ctx.state.condition:
                keys = dict.fromkeys((key for key, _ in ctx.state.snapshot()), _STALE)
        except Exception:  # the state itself failed: publish no keys rather than raise
            keys = {}
        return CycleResult(
            outcome=CycleOutcome.FAILURE,
            business=BusinessSnapshot(keys=keys, topics={}),
            completed_at=monotonic(),
            bootstrap_complete=ctx.cycle_state.bootstrap_complete,
            emptied_group_topics=(),
        )


def _persist_and_aggregate(
    ctx: CycleContext,
    evaluation: _KeyEvaluations,
    outcome: CycleOutcome,
    unknown: set[TopicPartitionKey],
    answered: set[TopicPartitionKey],
) -> tuple[BusinessSnapshot, list[GroupTopic]]:
    """Persist this cycle's per-key bookkeeping and GC under the lock, then aggregate;
    also returns every pair emptied since the last cycle."""
    with ctx.state.condition:
        ctx.state.note_cycle_outcome(
            complete_failure=(outcome is CycleOutcome.FAILURE),
            unknown_topic_partitions=unknown,
            answered_topic_partitions=answered,
        )
        ctx.state.update_last_states(evaluation.last_states)
        ctx.state.update_truncated_flags(evaluation.truncated_flags)
        for key in evaluation.reset_events:
            ctx.state.record_reset_event(*key)
        # A key deleted since the scan (GC above, or a tombstone) leaves this cycle's
        # result too, so an emptied pair's series, reset counter included, go at once.
        keys = {k: v for k, v in evaluation.keys.items() if ctx.state.get(*k) is not None}
        by_topic: dict[GroupTopic, list[DrainResult]] = {}
        for (group, topic, _partition), result in keys.items():
            by_topic.setdefault((group, topic), []).append(result)
        emptied = ctx.state.drain_emptied_group_topics()  # incl. note_cycle_outcome's own
        reset_totals = {gt: ctx.state.offset_reset_total(*gt) for gt in by_topic}
    max_drain_time = ctx.settings.max_drain_time_seconds
    topics = {
        gt: aggregate_group_topic(results, max_drain_time, reset_totals[gt])
        for gt, results in by_topic.items()
    }
    diagnostics = {k: d for k, d in evaluation.diagnostics.items() if k in keys}
    return BusinessSnapshot(keys=keys, topics=topics, diagnostics=diagnostics), emptied


def _evaluate_keys(
    stale: list[_KeyView],
    live: list[_KeyView],
    barrier_state: BarrierState,
    watermarks: dict[TopicPartitionKey, WatermarkResult],
    cycle_state: CycleState,
    settings: Settings,
) -> _KeyEvaluations:
    """Evaluate `live` keys; `stale` keys are forced `stale` without it."""
    result = _KeyEvaluations()
    cycle_state.max_pair_skew_seconds = 0.0

    for view in stale:
        result.keys[view.key] = _STALE
        result.last_states[view.key] = KeyState.STALE

    for view in live:
        committed_offset, _cut_at = view.samples[-1]
        offsets_valid_as_of = barrier_state.offsets_valid_as_of[view.coordinator_partition]
        watermark_result = watermarks.get((view.key[1], view.key[2]))
        wm = watermark_result if isinstance(watermark_result, WatermarkSuccess) else None
        high_watermark = wm.offset if wm else None
        pair_skew_seconds = wm.observed_at.monotonic - offsets_valid_as_of if wm else 0.0

        outcome = evaluate_key_for_cycle(
            KeyCycleInputs(
                committed_offset,
                high_watermark,
                pair_skew_seconds,
                view.samples,
                view.last_state == KeyState.RESET,
                view.previously_truncated,
                settings.collection_interval_seconds,
                settings.max_pair_skew_seconds,
                settings.max_drain_time_seconds,
            )
        )
        if outcome.drain.state == KeyState.STALE:
            cycle_state.record_error("calculation")
        result.truncated_flags[view.key] = outcome.truncated_flag
        if outcome.is_new_reset_event:
            result.reset_events.append(view.key)
        result.keys[view.key] = outcome.drain
        result.last_states[view.key] = outcome.next_state
        if outcome.drain.raw_backlog is not None and wm is not None:  # a valid pair
            cycle_state.max_pair_skew_seconds = max(
                cycle_state.max_pair_skew_seconds, pair_skew_seconds
            )
            result.oldest_valid_as_of = min(result.oldest_valid_as_of, offsets_valid_as_of)
            result.oldest_watermark_at = min(result.oldest_watermark_at, wm.observed_at.monotonic)
        if settings.diagnostic_metrics_enabled:
            result.diagnostics[view.key] = KeyDiagnostics(
                committed_offset,
                high_watermark,
                outcome.rate,
                offsets_valid_as_of,
                (wm.observed_at.monotonic, wm.observed_at.wall) if wm else None,
            )

    return result


def _record_ages(cycle_state: CycleState, evaluation: _KeyEvaluations, completed_at: float) -> None:
    """`cycle_completed_at` minus the oldest input a valid pair used; 0 with none."""
    committed, watermark = (
        completed_at - oldest if oldest != math.inf else 0.0
        for oldest in (evaluation.oldest_valid_as_of, evaluation.oldest_watermark_at)
    )
    cycle_state.max_committed_offset_age_seconds = committed
    cycle_state.max_watermark_age_seconds = watermark


class Publisher:
    """Double-buffered business snapshot with fail-closed/grace and availability gauges."""

    def __init__(
        self,
        *,
        fail_closed: bool,
        snapshot_grace_seconds: float,
        collection_interval_seconds: float,
    ) -> None:
        self._lock = threading.Lock()
        self._fail_closed = fail_closed
        self._snapshot_grace_seconds = snapshot_grace_seconds
        self._interval_seconds = collection_interval_seconds
        self._business: BusinessSnapshot | None = None
        self._last_success_at: float | None = None
        self._last_completed_at: float | None = None
        self._available = False
        self._stale = False
        self.last_outcome: CycleOutcome | None = None
        self.bootstrap_complete = False

    def publish(self, result: CycleResult) -> None:
        """Swap in one cycle's result. Never publishes a partially built snapshot."""
        # Fail closed: only the state series survives a failed cycle. It can still hold
        # evaluated values (a group-auth failure evaluates keys normally), so they are dropped
        # rather than relied on being absent; diagnostics go too, since committed offset and
        # high watermark would reveal the lag. Built outside the lock scrapes take.
        states_only = (
            BusinessSnapshot(
                keys={
                    k: DrainResult(r.state, None, None, False)
                    for k, r in result.business.keys.items()
                },
                topics={},
            )
            if result.outcome is CycleOutcome.FAILURE
            else None
        )
        with self._lock:
            self.last_outcome = result.outcome
            self._last_completed_at = result.completed_at
            self.bootstrap_complete = result.bootstrap_complete
            if not result.bootstrap_complete:
                self._business, self._available, self._stale = None, False, False
                return
            if result.outcome is not CycleOutcome.FAILURE:
                self._business = result.business
                self._last_success_at = result.completed_at
                self._available = _has_valid_result(result.business)
                self._stale = False
                return
            if (
                not self._fail_closed
                and self._last_success_at is not None
                and result.completed_at - self._last_success_at <= self._snapshot_grace_seconds
            ):
                self._stale = True
                return
            self._business, self._available, self._stale = states_only, False, False

    @property
    def business(self) -> BusinessSnapshot | None:
        """The currently published business snapshot, or `None` when none is available."""
        with self._lock:
            return self._business

    @property
    def business_metrics_available(self) -> bool:
        with self._lock:
            return self._available

    @property
    def business_metrics_stale(self) -> bool:
        with self._lock:
            return self._stale

    def is_ready(self, now_monotonic: float) -> bool:
        """Readiness: bootstrapped, last cycle not a complete failure, and recent."""
        with self._lock:
            if not self.bootstrap_complete or self.last_outcome in (None, CycleOutcome.FAILURE):
                return False
            if self._last_completed_at is None:
                return False
            return now_monotonic - self._last_completed_at <= 2 * self._interval_seconds


@dataclass
class Scheduler:
    """Fixed-interval, non-overlapping cycle scheduler."""

    interval_seconds: float
    monotonic: Callable[[], float] = time.monotonic
    wait: Callable[[float], None] = time.sleep
    _next_due: float | None = field(default=None, init=False, repr=False)

    def run_once(self, cycle: Callable[[], None]) -> None:
        """Block until due, run `cycle` once, then schedule the next tick. An overrunning cycle
        skips missed ticks instead of queuing them, so cycles never overlap."""
        due = self._next_due
        now_ = self.monotonic()
        if due is None:
            due = now_
        elif now_ < due:
            self.wait(due - now_)

        cycle()

        finished = self.monotonic()
        due += self.interval_seconds
        if finished > due:
            behind = finished - due
            due += (int(behind // self.interval_seconds) + 1) * self.interval_seconds
        self._next_due = due
