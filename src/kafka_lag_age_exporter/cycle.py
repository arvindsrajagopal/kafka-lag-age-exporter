"""Scheduler, cycle outcome, and snapshot publishing."""

from __future__ import annotations

import logging
import math
import threading
import time
import traceback
from collections import Counter
from collections.abc import Callable, Container, Sequence
from dataclasses import dataclass, field
from enum import StrEnum

from confluent_kafka import Consumer
from confluent_kafka.admin import AdminClient

from kafka_lag_age_exporter.barrier import BarrierResult, BarrierState, run_barrier
from kafka_lag_age_exporter.clock import ClockReading
from kafka_lag_age_exporter.clock import now as clock_now
from kafka_lag_age_exporter.config import Settings
from kafka_lag_age_exporter.engine import (
    KeyDiagnostics,
    KeyState,
    LagAgeInputs,
    LagAgeResult,
    TopicLagAge,
    aggregate_lag_age,
    evaluate_lag_age,
)
from kafka_lag_age_exporter.state import StreamState, WatermarkHistory
from kafka_lag_age_exporter.watermarks import (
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
_STALE = LagAgeResult.omitted(KeyState.STALE)
logger = logging.getLogger(__name__)


class CycleOutcome(StrEnum):
    """Cycle outcome: how much of the cycle succeeded."""

    SUCCESS = "success"
    PARTIAL = "partial"
    FAILURE = "failure"
    UNKNOWN = "unknown"  # bootstrap incomplete, with no complete-failure condition

    @property
    def succeeded(self) -> bool:
        return self in (CycleOutcome.SUCCESS, CycleOutcome.PARTIAL)


@dataclass(frozen=True)
class BusinessSnapshot:
    """One cycle's complete business data, swapped in atomically."""

    keys: dict[GroupTopicPartition, LagAgeResult]
    topics: dict[GroupTopic, TopicLagAge]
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
    max_committed_offset_age_seconds: float = 0.0  # at cycle completion, valid pairs; 0 if none
    max_watermark_age_seconds: float = 0.0  # likewise
    groups_monitored: int = 0  # from `run_cycle`'s own locked snapshot scan
    group_partitions_monitored: int = 0
    topic_partitions_monitored: int = 0
    watermark_history_entries: int = 0  # read from state once per cycle, not per scrape
    last_group_auth_errors_total: int = 0  # `run_cycle`'s own cross-cycle delta
    _errors_lock: threading.Lock = field(default_factory=threading.Lock, repr=False)

    def record_error(self, error_class: str) -> None:
        # The metrics-reload thread also records here; the lock only prevents a lost increment
        # between the two writers, not `collect()`'s unsynchronized read.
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
    cut_offset: int | None
    decode_error: bool
    previously_truncated: bool


@dataclass
class _KeyEvaluations:
    """Per-key results, the bookkeeping `_persist_and_aggregate` persists, and age inputs."""

    keys: dict[GroupTopicPartition, LagAgeResult] = field(default_factory=dict)
    truncated_flags: dict[GroupTopicPartition, bool] = field(default_factory=dict)
    reset_events: list[GroupTopicPartition] = field(default_factory=list)
    diagnostics: dict[GroupTopicPartition, KeyDiagnostics] = field(default_factory=dict)
    oldest_valid_as_of: float = math.inf  # over valid pairs; inf with none
    oldest_watermark_at: float = math.inf


def _note_group_auth_errors(ctx: CycleContext, total: int) -> bool:
    """Whether `MONITORING_GROUP_ID` ever hit a FindCoordinator auth failure (missing Describe
    ACL). librdkafka reports it once and nothing retries it for an assign()-only consumer, so a
    new occurrence is counted and the result stays `True` from then on."""
    if total > ctx.cycle_state.last_group_auth_errors_total:
        ctx.cycle_state.record_error("auth")
        ctx.cycle_state.last_group_auth_errors_total = total
    return ctx.cycle_state.last_group_auth_errors_total > 0


def _watermark_error_class(reason: str) -> str:
    return reason if reason in ("auth", "connectivity") else "watermark"


def _classify_outcome(
    total_partitions: int,
    barrier: BarrierResult,
    watermarks: dict[TopicPartitionKey, WatermarkResult],
    group_auth_failed: bool,
) -> CycleOutcome:
    """Cycle outcome; bootstrap barrier timeouts never set it, a missing Describe ACL fails it."""
    watermark_all_failed = bool(watermarks) and not any(
        isinstance(r, WatermarkSuccess) for r in watermarks.values()
    )
    if group_auth_failed or watermark_all_failed:
        return CycleOutcome.FAILURE
    if not barrier.bootstrap_complete:
        return CycleOutcome.UNKNOWN
    if total_partitions > 0 and not barrier.passed_partitions:
        return CycleOutcome.FAILURE
    watermark_failed = any(isinstance(r, WatermarkFailure) for r in watermarks.values())
    if barrier.timed_out_partitions or watermark_failed:
        return CycleOutcome.PARTIAL
    return CycleOutcome.SUCCESS


def _split_fresh(
    views: list[_KeyView], timed_out: frozenset[int], stamped: Container[int]
) -> tuple[list[tuple[_KeyView, int]], list[_KeyView]]:
    """Keys to evaluate, each with its fresh cut's committed offset, and keys forced `stale`."""
    live: list[tuple[_KeyView, int]] = []
    stale: list[_KeyView] = []
    for view in views:
        p = view.coordinator_partition
        # Stale: barrier-timed-out, never-stamped partition, decode error, or no cut yet (a key
        # the poll thread admitted after the cut).
        if view.cut_offset is None or view.decode_error or p in timed_out or p not in stamped:
            stale.append(view)
        else:
            live.append((view, view.cut_offset))
    return live, stale


def run_cycle(
    ctx: CycleContext,
    monotonic: Callable[[], float] = time.monotonic,
    now: Callable[[], ClockReading] = clock_now,
) -> CycleResult:
    """Run one cycle: barrier, watermarks, history, per-key evaluation, bookkeeping (GC, reset
    flags), aggregation. Never raises: an unhandled exception is itself a complete failure."""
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
                    gp.cut_offset,
                    gp.decode_error,
                    gp.previously_truncated,
                )
                for (group, topic, partition), gp in ctx.state.snapshot()
            ]
        auth_failed = _note_group_auth_errors(ctx, ctx.state.group_auth_errors_total)
        # From this locked scan, not an O(keys) pass per scrape (HealthCollector reads these).
        ctx.cycle_state.groups_monitored = len({v.key[0] for v in views})
        ctx.cycle_state.group_partitions_monitored = len(views)
        ctx.cycle_state.topic_partitions_monitored = len({(v.key[1], v.key[2]) for v in views})
        live, stale = _split_fresh(
            views, barrier.timed_out_partitions, ctx.barrier_state.offsets_valid_as_of
        )
        needed = {(v.key[1], v.key[2]) for v, _ in live}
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
        outcome = _classify_outcome(len(ctx.applied_position), barrier, watermarks, auth_failed)
        observed = _record_watermarks(ctx.state, watermarks)
        evaluation = _evaluate_keys(
            stale, live, ctx.barrier_state, observed, ctx.cycle_state, settings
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
    except Exception as exc:
        ctx.cycle_state.record_error("internal")
        _log_internal_error(exc)
        # A raised cycle evaluated no valid pair: don't keep exporting an earlier cycle's values.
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


def _log_internal_error(exc: Exception) -> None:
    """One ERROR line with the exception type and traceback frames."""
    # Never the message, args or exc_info: an exception's text can carry hosts or credentials.
    frames = [
        {"file": frame.filename, "line": frame.lineno, "function": frame.name}
        for frame in traceback.extract_tb(exc.__traceback__)
    ]
    logger.error(
        "unhandled exception in a collection cycle",
        extra={"error_class": "internal", "exception_type": type(exc).__name__, "frames": frames},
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
        ctx.state.update_truncated_flags(evaluation.truncated_flags)
        for key in evaluation.reset_events:
            ctx.state.record_reset_event(*key)
        # A key deleted since the scan (GC above, or a tombstone) leaves this cycle's
        # result too, so an emptied pair's series, reset counter included, go at once.
        keys = {k: v for k, v in evaluation.keys.items() if ctx.state.get(*k) is not None}
        by_topic: dict[GroupTopic, list[LagAgeResult]] = {}
        for (group, topic, _partition), result in keys.items():
            by_topic.setdefault((group, topic), []).append(result)
        emptied = ctx.state.drain_emptied_group_topics()  # incl. note_cycle_outcome's own
        reset_totals = {gt: ctx.state.offset_reset_total(*gt) for gt in by_topic}
        # After this cycle's GC, so a deleted partition's history leaves the gauge at once.
        ctx.cycle_state.watermark_history_entries = ctx.state.watermark_history_entries
    topics = {gt: aggregate_lag_age(results, reset_totals[gt]) for gt, results in by_topic.items()}
    diagnostics = {k: d for k, d in evaluation.diagnostics.items() if k in keys}
    return BusinessSnapshot(keys=keys, topics=topics, diagnostics=diagnostics), emptied


Observed = dict[TopicPartitionKey, tuple[WatermarkSuccess, WatermarkHistory]]


def _record_watermarks(
    state: StreamState, watermarks: dict[TopicPartitionKey, WatermarkResult]
) -> Observed:
    """Add this cycle's valid watermarks to their histories; return each with its history."""
    # Only the cycle thread changes a history, so evaluation reads the returned objects after the
    # lock is released; a key deleted meanwhile only drops the history from the state's index.
    observed: Observed = {}
    with state.condition:
        for (topic, partition), result in watermarks.items():
            if isinstance(result, WatermarkFailure) and result.reason == "unknown_topic":
                # A recreated topic may already be past the old high watermark, so no decrease
                # would ever reveal it: a topic that does not exist keeps no history.
                state.forget_watermark_history(topic, partition)
                continue
            # A negative offset is a failure, never a watermark; it would restart the history.
            if not isinstance(result, WatermarkSuccess) or result.offset < 0:
                continue
            history = state.observe_watermark(
                topic, partition, result.offset, result.observed_at.monotonic
            )
            if history is not None:
                observed[(topic, partition)] = (result, history)
    return observed


def _evaluate_keys(
    stale: list[_KeyView],
    live: list[tuple[_KeyView, int]],
    barrier_state: BarrierState,
    observed: Observed,
    cycle_state: CycleState,
    settings: Settings,
) -> _KeyEvaluations:
    """Evaluate `live` keys; `stale` keys are forced `stale` without it."""
    result = _KeyEvaluations(keys=dict.fromkeys((view.key for view in stale), _STALE))
    cycle_state.max_pair_skew_seconds = 0.0
    max_pair_skew = settings.max_pair_skew_seconds
    max_history = settings.lag_age_max_history_seconds
    for view, committed_offset in live:
        offsets_valid_as_of = barrier_state.offsets_valid_as_of[view.coordinator_partition]
        wm, history = observed.get((view.key[1], view.key[2]), (None, None))
        watermarks: Sequence[int]
        seen: Sequence[float]
        if wm is not None and history is not None:
            high_watermark: int | None = wm.offset
            pair_skew_seconds = wm.observed_at.monotonic - offsets_valid_as_of
            watermarks, seen, started_at = history.watermarks, history.seen, history.started_at
        else:  # unavailable: the history is never read
            high_watermark, pair_skew_seconds, watermarks, seen, started_at = None, 0.0, (), (), 0.0

        outcome = evaluate_lag_age(
            LagAgeInputs(
                committed_offset=committed_offset,
                high_watermark=high_watermark,
                pair_skew_seconds=pair_skew_seconds,
                history_watermarks=watermarks,
                history_seen=seen,
                history_started_at=started_at,
                previously_truncated=view.previously_truncated,
                max_pair_skew_seconds=max_pair_skew,
                max_history_seconds=max_history,
            )
        )
        if outcome.result.state == KeyState.STALE:
            cycle_state.record_error("calculation")
        result.truncated_flags[view.key] = outcome.truncated_flag
        if outcome.is_new_reset_event:
            result.reset_events.append(view.key)
        result.keys[view.key] = outcome.result
        if outcome.result.raw_backlog is not None and wm is not None:  # a valid pair
            cycle_state.max_pair_skew_seconds = max(
                cycle_state.max_pair_skew_seconds, pair_skew_seconds
            )
            result.oldest_valid_as_of = min(result.oldest_valid_as_of, offsets_valid_as_of)
            result.oldest_watermark_at = min(result.oldest_watermark_at, wm.observed_at.monotonic)
        if settings.diagnostic_metrics_enabled:
            result.diagnostics[view.key] = KeyDiagnostics(
                committed_offset,
                high_watermark,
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
        # Fail closed: only the state series survives a failed cycle. Evaluated values (a
        # group-auth failure evaluates keys normally) and diagnostics, which would reveal the
        # lag, are dropped rather than relied on being absent. Built outside the scrape lock.
        states_only = (
            BusinessSnapshot(
                keys={k: LagAgeResult.omitted(r.state) for k, r in result.business.keys.items()},
                topics={},
            )
            if result.outcome is CycleOutcome.FAILURE
            else None
        )
        available = states_only is None and any(
            r.raw_backlog is not None for r in result.business.keys.values()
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
                if result.outcome.succeeded:
                    self._last_success_at = result.completed_at
                self._available = available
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
            last = self._last_completed_at
            return last is not None and now_monotonic - last <= 2 * self._interval_seconds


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
