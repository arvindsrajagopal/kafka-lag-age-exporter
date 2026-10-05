"""Unit and property tests for lag age, its states, and its aggregation in `engine.py`."""

from __future__ import annotations

from collections.abc import Sequence

from hypothesis import given, settings
from hypothesis import strategies as st

from backlog_drain_exporter.engine import (
    KeyState,
    LagAgeInputs,
    LagAgeResult,
    aggregate_lag_age,
    evaluate_lag_age,
)
from backlog_drain_exporter.state import HistoryLimits, WatermarkHistory

TEN = 10 * 3600.0  # 10:00:00 in seconds
_EXAMPLE = ([1000, 1100, 1200, 1300], [TEN, TEN + 15, TEN + 30, TEN + 45])


def _inputs(
    committed: int,
    high_watermark: int | None = 1300,
    history: tuple[Sequence[int], Sequence[float]] = _EXAMPLE,
    *,
    started_at: float | None = None,
    pair_skew: float = 1.0,
    previously_truncated: bool = False,
    max_history: float = 43200,
) -> LagAgeInputs:
    watermarks, seen = history
    return LagAgeInputs(
        committed_offset=committed,
        high_watermark=high_watermark,
        pair_skew_seconds=pair_skew,
        history_watermarks=watermarks,
        history_seen=seen,
        history_started_at=seen[0] if started_at is None else started_at,
        previously_truncated=previously_truncated,
        max_pair_skew_seconds=30,
        max_history_seconds=max_history,
    )


def _result(inputs: LagAgeInputs) -> LagAgeResult:
    return evaluate_lag_age(inputs).result


def test_the_newest_entry_at_or_below_the_committed_offset_gives_the_age() -> None:
    # Committed 1050: still unwritten at 10:00:00 (1000), written by 10:00:15 (1100).
    assert _result(_inputs(1050)) == LagAgeResult(KeyState.OK, 250, 45.0, False)


def test_an_entry_equal_to_the_committed_offset_is_used() -> None:
    assert _result(_inputs(1100)) == LagAgeResult(KeyState.OK, 200, 30.0, False)


def test_caught_up_is_zero_even_on_the_first_observation() -> None:
    first = ([1300], [TEN])

    assert _result(_inputs(1300, history=first)) == LagAgeResult(KeyState.OK, 0, 0.0, False)


def test_committed_ahead_of_the_watermark_is_reset_with_nothing_published() -> None:
    assert _result(_inputs(1301)) == LagAgeResult(KeyState.RESET, None, None, False)


def test_no_watermark_is_unavailable() -> None:
    assert _result(_inputs(1050, high_watermark=None)) == LagAgeResult(
        KeyState.UNAVAILABLE, None, None, False
    )


def test_too_much_pair_skew_is_stale() -> None:
    assert _result(_inputs(1050, pair_skew=31)) == LagAgeResult(KeyState.STALE, None, None, False)


def test_history_that_starts_after_the_lag_gives_an_at_least_value() -> None:
    assert _result(_inputs(900)) == LagAgeResult(KeyState.OK, 400, 45.0, True)


def test_an_idle_partition_after_a_restart_grows_from_started_at() -> None:
    # One entry whose time keeps moving forward; the group fell behind before the restart.
    idle = ([1000], [TEN + 1800])

    result = _result(_inputs(950, high_watermark=1000, history=idle, started_at=TEN))

    assert result == LagAgeResult(KeyState.OK, 50, 1800.0, True)


def test_the_first_observation_of_a_lagging_key_is_warmup() -> None:
    first = ([1300], [TEN])

    assert _result(_inputs(900, history=first)) == LagAgeResult(KeyState.WARMUP, 400, None, False)


def test_a_missing_history_is_warmup_not_an_error() -> None:
    assert _result(_inputs(900, history=([], []), started_at=TEN)) == LagAgeResult(
        KeyState.WARMUP, 400, None, False
    )


def test_an_empty_partition_list_aggregates_to_omitted() -> None:
    aggregate = aggregate_lag_age([])

    assert (aggregate.offset_lag, aggregate.lag_age_seconds, aggregate.lag_age_capped) == (
        None,
        None,
        None,
    )


def test_an_age_beyond_the_maximum_history_is_clamped_and_flagged() -> None:
    history = ([1000, 1300], [TEN - 50000, TEN])

    assert _result(_inputs(1050, history=history, max_history=43200)) == LagAgeResult(
        KeyState.OK, 250, 43200.0, True
    )


def test_a_truncation_counts_once_per_event_and_survives_a_stale_cycle() -> None:
    first = evaluate_lag_age(_inputs(1301))
    stale = evaluate_lag_age(_inputs(1301, pair_skew=31, previously_truncated=True))
    again = evaluate_lag_age(_inputs(1301, previously_truncated=True))
    ended = evaluate_lag_age(_inputs(1050, previously_truncated=True))

    assert (first.is_new_reset_event, first.truncated_flag) == (True, True)
    assert (stale.is_new_reset_event, stale.truncated_flag) == (False, True)
    assert (again.is_new_reset_event, again.truncated_flag) == (False, True)
    assert (ended.is_new_reset_event, ended.truncated_flag) == (False, False)
    assert ended.result.state == KeyState.OK


def test_aggregate_is_the_worst_partition_with_summed_lag() -> None:
    partitions = [
        LagAgeResult(KeyState.OK, 10, 30.0, False),
        LagAgeResult(KeyState.OK, 0, 0.0, False),
        LagAgeResult(KeyState.OK, 5, 120.0, False),
    ]

    aggregate = aggregate_lag_age(partitions, reset_total=2)

    assert (aggregate.offset_lag, aggregate.lag_age_seconds, aggregate.lag_age_capped) == (
        15,
        120.0,
        False,
    )
    assert aggregate.reset_total == 2


def test_aggregate_is_at_least_when_any_partition_is() -> None:
    partitions = [
        LagAgeResult(KeyState.OK, 10, 3600.0, False),
        LagAgeResult(KeyState.OK, 5, 300.0, True),  # could really be older than 1 h
    ]

    aggregate = aggregate_lag_age(partitions)

    assert (aggregate.lag_age_seconds, aggregate.lag_age_capped) == (3600.0, True)


def test_aggregate_is_omitted_when_any_partition_is() -> None:
    partitions = [
        LagAgeResult(KeyState.OK, 10, 30.0, False),
        LagAgeResult(KeyState.WARMUP, 5, None, False),
    ]

    aggregate = aggregate_lag_age(partitions)

    assert (aggregate.offset_lag, aggregate.lag_age_seconds, aggregate.lag_age_capped) == (
        15,
        None,
        None,
    )


def test_aggregate_lag_is_omitted_when_any_partition_lag_is() -> None:
    partitions = [
        LagAgeResult(KeyState.OK, 10, 30.0, False),
        LagAgeResult(KeyState.UNAVAILABLE, None, None, False),
    ]

    assert aggregate_lag_age(partitions).offset_lag is None


_LIMITS = HistoryLimits(fine_history_seconds=60, coarse_step_seconds=30, max_history_seconds=300)


def _evaluate(history: WatermarkHistory, committed: int, watermark: int) -> LagAgeResult:
    return evaluate_lag_age(
        LagAgeInputs(
            committed_offset=committed,
            high_watermark=watermark,
            pair_skew_seconds=0.0,
            history_watermarks=history.watermarks,
            history_seen=history.seen,
            history_started_at=history.started_at,
            previously_truncated=False,
            max_pair_skew_seconds=30,
            max_history_seconds=300,
        )
    ).result


@settings(max_examples=300, deadline=None)
@given(
    committed=st.integers(min_value=0, max_value=40),
    ahead=st.integers(min_value=0, max_value=5),  # > 0: already behind when the history starts
    steps=st.lists(
        st.tuples(st.floats(min_value=1, max_value=40), st.integers(min_value=0, max_value=3)),
        min_size=1,
        max_size=80,
    ),
)
def test_lag_age_never_reads_low_never_falls_for_a_stopped_group_and_respects_the_maximum(
    committed: int, ahead: int, steps: list[tuple[float, int]]
) -> None:
    watermark = committed + ahead
    history = WatermarkHistory(watermark, 0.0)
    full: list[tuple[int, float]] = [(watermark, 0.0)]

    first = _evaluate(history, committed, watermark)
    assert first.state == (KeyState.WARMUP if ahead else KeyState.OK)

    t, previous = 0.0, 0.0
    for gap, growth in steps:
        t += gap
        watermark += growth
        history.observe(watermark, t, _LIMITS)
        full = [*full[:-1], (watermark, t)] if watermark == full[-1][0] else [*full, (watermark, t)]
        result = _evaluate(history, committed, watermark)

        assert result.state == KeyState.OK  # warmup only on the history's first observation
        age = result.lag_age_seconds
        assert age is not None
        assert (age == 0) == (watermark == committed)
        assert 0 <= age <= 300
        behind_since = [s for w, s in full if w <= committed]
        if behind_since:
            assert age >= min(t - behind_since[-1], 300)  # never low
        else:  # behind before the history started: only a lower bound is known
            assert result.capped
            assert age == min(t - history.started_at, 300)
        if result.capped:
            assert age <= min(t - history.started_at, 300)
        assert age >= previous  # the group never commits, so its age never falls
        previous = age
