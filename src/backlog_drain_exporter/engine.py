"""Rate, drain time, lag age, aggregation (pure)."""

from __future__ import annotations

from bisect import bisect_right
from collections.abc import Sequence
from dataclasses import dataclass
from enum import StrEnum

PROGRESS_WINDOW_SECONDS = 60.0  # fixed, not configurable; exported as-is


@dataclass(frozen=True)
class ProgressRate:
    """Committed-progress rate outcome for one key."""

    rate: float | None  # None: no baseline yet (warmup)
    backward_movement: bool  # newest sample regressed the committed offset


def committed_progress_rate(
    samples: Sequence[tuple[int, float]], collection_interval_seconds: float
) -> ProgressRate:
    """Rate from a key's ring-buffer samples, oldest first, newest being the current cut."""
    if len(samples) < 2:
        return ProgressRate(rate=None, backward_movement=False)

    now_offset, now_cut_at = samples[-1]
    if now_offset < samples[-2][0]:
        return ProgressRate(rate=None, backward_movement=True)

    gap_threshold = PROGRESS_WINDOW_SECONDS + 2 * collection_interval_seconds
    for index in range(len(samples) - 2, -1, -1):
        base_offset, base_cut_at = samples[index]
        elapsed = now_cut_at - base_cut_at
        if elapsed >= PROGRESS_WINDOW_SECONDS:
            if elapsed > gap_threshold:
                return ProgressRate(rate=None, backward_movement=False)
            if now_offset < base_offset:
                # A dip further back than the immediately preceding sample: still backward
                # movement (a negative rate is never computed), just not the adjacent case.
                return ProgressRate(rate=None, backward_movement=True)
            return ProgressRate(rate=(now_offset - base_offset) / elapsed, backward_movement=False)

    return ProgressRate(rate=None, backward_movement=False)


class KeyState(StrEnum):
    """Per-key state."""

    OK = "ok"
    WARMUP = "warmup"
    STALE = "stale"
    UNAVAILABLE = "unavailable"
    RESET = "reset"


@dataclass(frozen=True)
class DrainResult:
    """Per-key outcome for one cycle."""

    state: KeyState
    raw_backlog: int | None  # None: omitted (stale, unavailable, or committed > high_watermark)
    drain_time_seconds: float | None  # None: withheld (no baseline yet)
    capped: bool  # True when drain_time_seconds is the MAX_DRAIN_TIME_SECONDS ceiling


@dataclass(frozen=True)
class KeyDiagnostics:
    """Raw per-key diagnostic inputs, kept only when the toggle is enabled; metrics.py derives ages
    and wall-clock timestamps from these plus its own clock read."""

    committed_offset: int
    high_watermark: int | None
    rate: float | None
    offsets_valid_as_of: float  # monotonic
    watermark_observed: tuple[float, float] | None  # (monotonic, wall); None if unavailable
    # pair_skew_seconds is derivable as watermark_observed[0] - offsets_valid_as_of


@dataclass(frozen=True)
class KeyObservation:
    """Per-cycle inputs for one key's evaluation."""

    committed_offset: int
    high_watermark: int | None  # None: watermark unavailable this cycle; pair_skew_seconds unused
    pair_skew_seconds: float
    rate: ProgressRate
    previously_reset: bool  # state entering this cycle was `reset` (no post-event baseline yet)


def _resolve_state(
    observation: KeyObservation, max_pair_skew_seconds: float
) -> tuple[KeyState, int | None]:
    """State and raw backlog per key, plus the ok/warmup/reset split."""
    if observation.high_watermark is None:
        return KeyState.UNAVAILABLE, None
    if observation.pair_skew_seconds > max_pair_skew_seconds:
        return KeyState.STALE, None
    if observation.committed_offset > observation.high_watermark:
        return KeyState.RESET, None

    backlog = observation.high_watermark - observation.committed_offset
    rate = observation.rate
    if rate.rate is not None:
        return KeyState.OK, backlog
    if rate.backward_movement or observation.previously_reset:
        return KeyState.RESET, backlog
    return KeyState.WARMUP, backlog


def _drain_time(
    backlog: int, rate: float | None, max_drain_time_seconds: float
) -> tuple[float | None, bool]:
    """Drain-time value and capped flag for a known backlog."""
    if backlog == 0:
        return 0.0, False
    if rate is None or rate < 0:
        # A negative rate never reaches here from `committed_progress_rate`;
        # withholding here too keeps drain time >= 0 no matter what.
        return None, False
    if rate == 0:
        return float("inf"), False
    value = backlog / rate
    if value <= max_drain_time_seconds:
        return value, False
    return max_drain_time_seconds, True


@dataclass(frozen=True)
class TopicAggregate:
    """(group, topic) aggregate over its monitored partitions."""

    offset_lag: int | None  # None: omitted (a partition's lag is omitted)
    drain_time_seconds: float | None  # None: omitted (a partition's drain time is omitted)
    drain_time_capped: bool | None  # None: omitted when drain_time_seconds is omitted
    reset_total: int = 0  # offset_reset_total, passed through from state.py


def aggregate_group_topic(
    partitions: Sequence[DrainResult], max_drain_time_seconds: float, reset_total: int = 0
) -> TopicAggregate:
    """Combine one (group, topic)'s partition results."""
    lags = [partition.raw_backlog for partition in partitions]
    offset_lag: int | None = (
        None if any(lag is None for lag in lags) else sum(lag for lag in lags if lag is not None)
    )

    if any(partition.drain_time_seconds == float("inf") for partition in partitions):
        return TopicAggregate(offset_lag, float("inf"), False, reset_total)

    times = [partition.drain_time_seconds for partition in partitions]
    if any(time is None for time in times):
        return TopicAggregate(offset_lag, None, None, reset_total)

    drain_time_seconds = max(time for time in times if time is not None)
    capped = drain_time_seconds == max_drain_time_seconds and any(
        partition.drain_time_seconds == drain_time_seconds and partition.capped
        for partition in partitions
    )
    return TopicAggregate(offset_lag, drain_time_seconds, capped, reset_total)


def evaluate_key(
    observation: KeyObservation,
    *,
    max_pair_skew_seconds: float,
    max_drain_time_seconds: float,
) -> DrainResult:
    """One key's state and drain time for a cycle with a fresh cut."""
    state, backlog = _resolve_state(observation, max_pair_skew_seconds)
    if backlog is None:
        return DrainResult(state, None, None, False)
    drain_time_seconds, capped = _drain_time(backlog, observation.rate.rate, max_drain_time_seconds)
    return DrainResult(state, backlog, drain_time_seconds, capped)


NO_RATE_STATES = frozenset({KeyState.STALE, KeyState.UNAVAILABLE})  # cycles that evaluate no rate


def resolve_reset_event(
    result: DrainResult, rate: ProgressRate, previously_truncated: bool
) -> tuple[bool, bool]:
    """This cycle's (fresh reset event?, truncated flag to persist).
    `RESET` with no backlog (committed > high watermark) is new only the first cycle
    it holds; a backward move is always new. A stale or unavailable cycle cannot see whether a
    truncation still holds, so it carries the flag forward unchanged.
    """
    if result.state in NO_RATE_STATES:  # a lasting truncation stays one event across it
        return rate.backward_movement, previously_truncated
    is_truncated_now = result.state == KeyState.RESET and result.raw_backlog is None
    is_new_event = rate.backward_movement or (is_truncated_now and not previously_truncated)
    return is_new_event, is_truncated_now


@dataclass(frozen=True)
class KeyCycleResult:
    """One key's full per-cycle outcome: `evaluate_key` plus the reset-event bookkeeping cycle.py
    persists."""

    drain: DrainResult
    is_new_reset_event: bool
    truncated_flag: bool  # next cycle's `previously_truncated`
    next_state: KeyState  # next cycle's `previously_reset` source
    rate: float | None  # kafka_backlog_drain_committed_progress_rate


@dataclass(frozen=True)
class KeyCycleInputs:
    """Raw per-cycle inputs for one key, before `committed_progress_rate`."""

    committed_offset: int
    high_watermark: int | None
    pair_skew_seconds: float
    samples: Sequence[tuple[int, float]]
    previously_reset: bool
    previously_truncated: bool
    collection_interval_seconds: float
    max_pair_skew_seconds: float
    max_drain_time_seconds: float


def evaluate_key_for_cycle(inputs: KeyCycleInputs) -> KeyCycleResult:
    """`evaluate_key` from raw inputs, including the rate computation."""
    rate = committed_progress_rate(inputs.samples, inputs.collection_interval_seconds)
    observation = KeyObservation(
        inputs.committed_offset,
        inputs.high_watermark,
        inputs.pair_skew_seconds,
        rate,
        inputs.previously_reset,
    )
    drain = evaluate_key(
        observation,
        max_pair_skew_seconds=inputs.max_pair_skew_seconds,
        max_drain_time_seconds=inputs.max_drain_time_seconds,
    )
    is_new_event, truncated_flag = resolve_reset_event(drain, rate, inputs.previously_truncated)
    # A backward move starts `reset` even when this cycle itself is stale or unavailable.
    no_rate_reset = is_new_event and drain.state in NO_RATE_STATES
    next_state = KeyState.RESET if no_rate_reset else drain.state
    return KeyCycleResult(drain, is_new_event, truncated_flag, next_state, rate.rate)


@dataclass(frozen=True, slots=True)
class LagAgeResult:
    """Per-key lag-age outcome for one cycle."""

    state: KeyState
    raw_backlog: int | None  # None: omitted (stale, unavailable, or committed > high_watermark)
    lag_age_seconds: float | None  # None: omitted (those states, or warmup)
    capped: bool  # True for an "at least" value: history too short, or clamped at the maximum


@dataclass(frozen=True, slots=True)
class LagAgeInputs:
    """Per-cycle inputs for one key; the history already includes this cycle's watermark."""

    committed_offset: int
    high_watermark: int | None  # None: watermark unavailable this cycle
    pair_skew_seconds: float
    history_watermarks: Sequence[int]  # strictly increasing, newest last
    history_seen: Sequence[float]  # monotonic last-seen time of each entry
    history_started_at: float
    previously_truncated: bool
    max_pair_skew_seconds: float
    max_history_seconds: float


@dataclass(frozen=True, slots=True)
class LagAgeCycleResult:
    """One key's lag-age result plus the reset-event bookkeeping cycle.py persists."""

    result: LagAgeResult
    is_new_reset_event: bool
    truncated_flag: bool  # next cycle's `previously_truncated`


def _lag_age(inputs: LagAgeInputs) -> tuple[float | None, bool]:
    """Lag age and its "at least" flag for a key behind its high watermark."""
    seen = inputs.history_seen
    if not seen:
        return None, False  # no observation recorded yet: warmup, never an exception
    newest = seen[-1]
    index = bisect_right(inputs.history_watermarks, inputs.committed_offset) - 1
    if index >= 0:
        # The record at the committed offset was not yet written when entry `index` was last
        # seen, so this never reads low.
        age, capped = newest - seen[index], False
    elif inputs.history_started_at < newest:
        age, capped = newest - inputs.history_started_at, True
    else:
        return None, False  # the history's first observation: warmup
    if age > inputs.max_history_seconds:
        return inputs.max_history_seconds, True
    return age, capped


def evaluate_lag_age(inputs: LagAgeInputs) -> LagAgeCycleResult:
    """One key's state, backlog and lag age for a cycle with a fresh cut."""
    high_watermark = inputs.high_watermark
    if high_watermark is None:
        result = LagAgeResult(KeyState.UNAVAILABLE, None, None, False)
    elif inputs.pair_skew_seconds > inputs.max_pair_skew_seconds:
        result = LagAgeResult(KeyState.STALE, None, None, False)
    elif inputs.committed_offset > high_watermark:
        result = LagAgeResult(KeyState.RESET, None, None, False)
    elif inputs.committed_offset == high_watermark:
        result = LagAgeResult(KeyState.OK, 0, 0.0, False)
    else:
        age, capped = _lag_age(inputs)
        state = KeyState.WARMUP if age is None else KeyState.OK
        result = LagAgeResult(state, high_watermark - inputs.committed_offset, age, capped)

    if result.state in NO_RATE_STATES:  # cannot tell whether a truncation still holds
        return LagAgeCycleResult(result, False, inputs.previously_truncated)
    truncated = result.state == KeyState.RESET
    return LagAgeCycleResult(result, truncated and not inputs.previously_truncated, truncated)


@dataclass(frozen=True, slots=True)
class TopicLagAge:
    """(group, topic) lag-age aggregate over its monitored partitions."""

    offset_lag: int | None  # None: a partition's lag is omitted
    lag_age_seconds: float | None  # None: a partition's lag age is omitted
    lag_age_capped: bool | None  # None: omitted with lag_age_seconds
    reset_total: int = 0  # offset_reset_total, passed through from state.py


def aggregate_lag_age(partitions: Sequence[LagAgeResult], reset_total: int = 0) -> TopicLagAge:
    """Worst partition's lag age; "at least" if any partition's value is a lower bound."""
    if not partitions:  # nothing to aggregate: omit, never report a lag of 0
        return TopicLagAge(None, None, None, reset_total)
    lags = [partition.raw_backlog for partition in partitions]
    offset_lag = None if None in lags else sum(lag for lag in lags if lag is not None)
    ages = [partition.lag_age_seconds for partition in partitions]
    if None in ages:
        return TopicLagAge(offset_lag, None, None, reset_total)
    worst = max(age for age in ages if age is not None)
    return TopicLagAge(offset_lag, worst, any(p.capped for p in partitions), reset_total)
