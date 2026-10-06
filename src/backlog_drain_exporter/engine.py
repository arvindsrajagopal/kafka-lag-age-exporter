"""Lag age, per-key states, and group/topic aggregation (pure)."""

from __future__ import annotations

from bisect import bisect_right
from collections.abc import Sequence
from dataclasses import dataclass
from enum import StrEnum


class KeyState(StrEnum):
    """Per-key state."""

    OK = "ok"
    WARMUP = "warmup"
    STALE = "stale"
    UNAVAILABLE = "unavailable"
    RESET = "reset"


# States in which a key's committed offset is not compared with its high watermark, so whether
# a truncation still holds is unknown and its flag is carried over unchanged.
UNEVALUATED_STATES = frozenset({KeyState.STALE, KeyState.UNAVAILABLE})


@dataclass(frozen=True)
class KeyDiagnostics:
    """Raw per-key diagnostic inputs, kept only when the toggle is enabled; metrics.py derives ages
    and wall-clock timestamps from these plus its own clock read."""

    committed_offset: int
    high_watermark: int | None
    offsets_valid_as_of: float  # monotonic
    watermark_observed: tuple[float, float] | None  # (monotonic, wall); None if unavailable
    # pair_skew_seconds is derivable as watermark_observed[0] - offsets_valid_as_of


@dataclass(frozen=True, slots=True)
class LagAgeResult:
    """Per-key lag-age outcome for one cycle."""

    state: KeyState
    raw_backlog: int | None  # None: omitted (stale, unavailable, or committed > high_watermark)
    lag_age_seconds: float | None  # None: omitted (those states, or warmup)
    capped: bool  # True for an "at least" value: history too short, or clamped at the maximum

    @classmethod
    def omitted(cls, state: KeyState) -> LagAgeResult:
        """A result that publishes nothing but its state."""
        return cls(state, None, None, False)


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
        result = LagAgeResult.omitted(KeyState.UNAVAILABLE)
    elif inputs.pair_skew_seconds > inputs.max_pair_skew_seconds:
        result = LagAgeResult.omitted(KeyState.STALE)
    elif inputs.committed_offset > high_watermark:
        result = LagAgeResult.omitted(KeyState.RESET)
    elif inputs.committed_offset == high_watermark:
        result = LagAgeResult(KeyState.OK, 0, 0.0, False)
    else:
        age, capped = _lag_age(inputs)
        state = KeyState.WARMUP if age is None else KeyState.OK
        result = LagAgeResult(state, high_watermark - inputs.committed_offset, age, capped)

    if result.state in UNEVALUATED_STATES:  # cannot tell whether a truncation still holds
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
