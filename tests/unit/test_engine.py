"""Unit tests for committed-progress rate and drain time/state."""

from __future__ import annotations

from backlog_drain_exporter.engine import (
    DrainResult,
    KeyCycleInputs,
    KeyObservation,
    KeyState,
    ProgressRate,
    TopicAggregate,
    aggregate_group_topic,
    committed_progress_rate,
    evaluate_key,
    evaluate_key_for_cycle,
    resolve_reset_event,
)

_BASE_OBSERVATION = {
    "committed_offset": 100,
    "high_watermark": 100,
    "pair_skew_seconds": 0.0,
    "rate": ProgressRate(rate=None, backward_movement=False),
    "previously_reset": False,
}
_BASE_LIMITS = {
    "max_pair_skew_seconds": 30.0,
    "max_drain_time_seconds": 2592000.0,
}


def _evaluate(**overrides: object) -> DrainResult:
    observation_fields = {*_BASE_OBSERVATION}
    observation = {k: v for k, v in overrides.items() if k in observation_fields}
    limits = {k: v for k, v in overrides.items() if k not in observation_fields}
    return evaluate_key(
        KeyObservation(**{**_BASE_OBSERVATION, **observation}),
        **{**_BASE_LIMITS, **limits},
    )


def test_fewer_than_two_samples_is_warmup() -> None:
    result = committed_progress_rate([(100, 0.0)], collection_interval_seconds=15)

    assert result.rate is None
    assert result.backward_movement is False


def test_no_sample_reaches_the_60s_baseline_is_warmup() -> None:
    samples = [(100, 0.0), (110, 30.0), (120, 59.9)]

    result = committed_progress_rate(samples, collection_interval_seconds=15)

    assert result.rate is None
    assert result.backward_movement is False


def test_base_sample_is_the_newest_meeting_the_60s_threshold() -> None:
    # Candidates at elapsed 90s and 60s from now; the newest (60s) must win.
    samples = [(0, 0.0), (100, 30.0), (400, 90.0)]

    result = committed_progress_rate(samples, collection_interval_seconds=15)

    assert result.rate == (400 - 100) / 60.0


def test_actual_elapsed_seconds_used_not_hardcoded_60() -> None:
    samples = [(100, 0.0), (226, 61.3)]

    result = committed_progress_rate(samples, collection_interval_seconds=15)

    assert result.rate == (226 - 100) / 61.3


def test_gap_from_failed_cycles_beyond_60_plus_2x_interval_is_warmup() -> None:
    # interval=15 -> gap threshold is 90s; a lone 95s-old candidate is too stale to use.
    samples = [(100, 0.0), (200, 95.0)]

    result = committed_progress_rate(samples, collection_interval_seconds=15)

    assert result.rate is None
    assert result.backward_movement is False


def test_candidate_exactly_at_the_gap_threshold_is_still_usable() -> None:
    samples = [(100, 0.0), (200, 90.0)]

    result = committed_progress_rate(samples, collection_interval_seconds=15)

    assert result.rate == (200 - 100) / 90.0


def test_carried_forward_offset_yields_zero_rate() -> None:
    samples = [(100, 0.0), (100, 60.0)]

    result = committed_progress_rate(samples, collection_interval_seconds=15)

    assert result.rate == 0.0


def test_backward_movement_flagged_and_no_rate_computed() -> None:
    samples = [(100, 0.0), (50, 60.0)]

    result = committed_progress_rate(samples, collection_interval_seconds=15)

    assert result.rate is None
    assert result.backward_movement is True


def test_backward_movement_compares_only_the_immediately_preceding_sample() -> None:
    # An earlier drop (10 -> 5) already happened; the newest step (5 -> 20) is forward.
    samples = [(10, 0.0), (5, 60.0), (20, 120.0)]

    result = committed_progress_rate(samples, collection_interval_seconds=15)

    assert result.backward_movement is False
    assert result.rate == (20 - 5) / 60.0


def test_watermark_unavailable_is_unavailable_state_regardless_of_skew() -> None:
    result = _evaluate(high_watermark=None, pair_skew_seconds=1000.0)

    assert result == DrainResult(KeyState.UNAVAILABLE, None, None, False)


def test_skew_over_threshold_is_stale() -> None:
    result = _evaluate(pair_skew_seconds=31.0, max_pair_skew_seconds=30.0)

    assert result == DrainResult(KeyState.STALE, None, None, False)


def test_skew_at_threshold_is_not_stale() -> None:
    result = _evaluate(
        committed_offset=100, high_watermark=100, pair_skew_seconds=30.0, max_pair_skew_seconds=30.0
    )

    assert result.state != KeyState.STALE


def test_committed_over_high_watermark_is_reset_with_no_backlog() -> None:
    result = _evaluate(committed_offset=101, high_watermark=100)

    assert result == DrainResult(KeyState.RESET, None, None, False)


def test_zero_backlog_drains_to_zero_during_warmup() -> None:
    result = _evaluate(committed_offset=100, high_watermark=100, previously_reset=False)

    assert result == DrainResult(KeyState.WARMUP, 0, 0.0, False)


def test_zero_backlog_drains_to_zero_post_reset() -> None:
    result = _evaluate(committed_offset=100, high_watermark=100, previously_reset=True)

    assert result == DrainResult(KeyState.RESET, 0, 0.0, False)


def test_zero_backlog_drains_to_zero_when_ok() -> None:
    result = _evaluate(
        committed_offset=100,
        high_watermark=100,
        rate=ProgressRate(rate=5.0, backward_movement=False),
    )

    assert result == DrainResult(KeyState.OK, 0, 0.0, False)


def test_positive_backlog_no_baseline_is_warmup_and_omitted() -> None:
    result = _evaluate(committed_offset=50, high_watermark=100, previously_reset=False)

    assert result == DrainResult(KeyState.WARMUP, 50, None, False)


def test_positive_backlog_no_baseline_after_backward_movement_is_reset() -> None:
    result = _evaluate(
        committed_offset=50,
        high_watermark=100,
        rate=ProgressRate(rate=None, backward_movement=True),
        previously_reset=False,
    )

    assert result == DrainResult(KeyState.RESET, 50, None, False)


def test_positive_backlog_no_baseline_continuing_reset_is_reset() -> None:
    result = _evaluate(committed_offset=50, high_watermark=100, previously_reset=True)

    assert result == DrainResult(KeyState.RESET, 50, None, False)


def test_positive_backlog_zero_rate_is_plus_inf_ok_and_not_capped() -> None:
    result = _evaluate(
        committed_offset=50,
        high_watermark=100,
        rate=ProgressRate(rate=0.0, backward_movement=False),
        previously_reset=True,
    )

    assert result == DrainResult(KeyState.OK, 50, float("inf"), False)


def test_positive_backlog_positive_rate_under_ceiling_is_finite_ok() -> None:
    result = _evaluate(
        committed_offset=0,
        high_watermark=100,
        rate=ProgressRate(rate=10.0, backward_movement=False),
        max_drain_time_seconds=2592000.0,
    )

    assert result == DrainResult(KeyState.OK, 100, 10.0, False)


def test_positive_backlog_positive_rate_at_ceiling_is_not_capped() -> None:
    result = _evaluate(
        committed_offset=0,
        high_watermark=100,
        rate=ProgressRate(rate=1.0, backward_movement=False),
        max_drain_time_seconds=100.0,
    )

    assert result == DrainResult(KeyState.OK, 100, 100.0, False)


def test_positive_backlog_positive_rate_over_ceiling_is_capped() -> None:
    result = _evaluate(
        committed_offset=0,
        high_watermark=100,
        rate=ProgressRate(rate=1.0, backward_movement=False),
        max_drain_time_seconds=50.0,
    )

    assert result == DrainResult(KeyState.OK, 100, 50.0, True)


def test_stopped_group_caught_up_is_ok_plus_inf_never_stale() -> None:
    # No commits for 10 minutes but the exporter is caught up: skew stays low regardless.
    result = _evaluate(
        committed_offset=50,
        high_watermark=100,
        pair_skew_seconds=0.0,
        max_pair_skew_seconds=30.0,
        rate=ProgressRate(rate=0.0, backward_movement=False),
    )

    assert result.state == KeyState.OK
    assert result.drain_time_seconds == float("inf")


def test_idle_caught_up_group_drains_zero_indefinitely() -> None:
    result = _evaluate(
        committed_offset=100,
        high_watermark=100,
        rate=ProgressRate(rate=0.0, backward_movement=False),
    )

    assert result == DrainResult(KeyState.OK, 0, 0.0, False)


def test_aggregate_lag_sums_across_partitions() -> None:
    partitions = [
        DrainResult(KeyState.OK, 100, 10.0, False),
        DrainResult(KeyState.OK, 50, 5.0, False),
    ]

    result = aggregate_group_topic(partitions, max_drain_time_seconds=2592000.0)

    assert result == TopicAggregate(150, 10.0, False)


def test_aggregate_lag_omitted_when_any_partition_lag_omitted() -> None:
    partitions = [
        DrainResult(KeyState.OK, 100, 10.0, False),
        DrainResult(KeyState.STALE, None, None, False),
    ]

    result = aggregate_group_topic(partitions, max_drain_time_seconds=2592000.0)

    assert result.offset_lag is None


def test_aggregate_plus_inf_dominates_even_with_withheld_partitions() -> None:
    partitions = [
        DrainResult(KeyState.OK, 100, float("inf"), False),
        DrainResult(KeyState.WARMUP, 50, None, False),
    ]

    result = aggregate_group_topic(partitions, max_drain_time_seconds=2592000.0)

    assert result.drain_time_seconds == float("inf")
    assert result.drain_time_capped is False


def test_aggregate_withheld_when_any_partition_drain_time_omitted_and_none_is_inf() -> None:
    partitions = [
        DrainResult(KeyState.OK, 100, 10.0, False),
        DrainResult(KeyState.WARMUP, 50, None, False),
    ]

    result = aggregate_group_topic(partitions, max_drain_time_seconds=2592000.0)

    assert result.drain_time_seconds is None
    assert result.drain_time_capped is None
    assert result.offset_lag == 150


def test_aggregate_capped_when_max_partition_was_capped() -> None:
    partitions = [
        DrainResult(KeyState.OK, 100, 50.0, True),
        DrainResult(KeyState.OK, 10, 5.0, False),
    ]

    result = aggregate_group_topic(partitions, max_drain_time_seconds=50.0)

    assert result == TopicAggregate(110, 50.0, True)


def test_aggregate_not_capped_when_max_equals_ceiling_without_capping() -> None:
    # A true (uncapped) drain time can coincidentally equal the ceiling.
    partitions = [
        DrainResult(KeyState.OK, 100, 50.0, False),
        DrainResult(KeyState.OK, 10, 5.0, False),
    ]

    result = aggregate_group_topic(partitions, max_drain_time_seconds=50.0)

    assert result == TopicAggregate(110, 50.0, False)


def test_aggregate_passes_through_reset_total() -> None:
    partitions = [DrainResult(KeyState.OK, 100, 10.0, False)]

    result = aggregate_group_topic(partitions, max_drain_time_seconds=2592000.0, reset_total=3)

    assert result.reset_total == 3


def test_aggregate_reset_total_defaults_to_zero() -> None:
    partitions = [DrainResult(KeyState.OK, 100, 10.0, False)]

    result = aggregate_group_topic(partitions, max_drain_time_seconds=2592000.0)

    assert result.reset_total == 0


def test_resolve_reset_event_backward_movement_is_always_new() -> None:
    result = DrainResult(KeyState.RESET, 150, None, False)  # backward-move RESET: backlog published
    rate = ProgressRate(rate=None, backward_movement=True)

    is_new, is_truncated = resolve_reset_event(result, rate, previously_truncated=True)

    assert is_new is True
    assert is_truncated is False


def test_resolve_reset_event_truncation_is_new_only_the_first_cycle() -> None:
    result = DrainResult(KeyState.RESET, None, None, False)  # committed ahead: no backlog
    rate = ProgressRate(rate=None, backward_movement=False)

    first = resolve_reset_event(result, rate, previously_truncated=False)
    held = resolve_reset_event(result, rate, previously_truncated=True)

    assert first == (True, True)
    assert held == (False, True)


def test_resolve_reset_event_ok_state_is_never_a_reset_event() -> None:
    result = DrainResult(KeyState.OK, 10, 5.0, False)
    rate = ProgressRate(rate=1.0, backward_movement=False)

    assert resolve_reset_event(result, rate, previously_truncated=False) == (False, False)


def _cycle_inputs(**overrides: object) -> KeyCycleInputs:
    fields: dict[str, object] = {
        "committed_offset": 100,
        "high_watermark": 100,
        "pair_skew_seconds": 0.0,
        "samples": [(100, 0.0)],
        "previously_reset": False,
        "previously_truncated": False,
        "collection_interval_seconds": 15.0,
        "max_pair_skew_seconds": 30.0,
        "max_drain_time_seconds": 2592000.0,
    }
    fields.update(overrides)
    return KeyCycleInputs(**fields)  # type: ignore[arg-type]


def test_evaluate_key_for_cycle_flags_a_fresh_truncation_event() -> None:
    inputs = _cycle_inputs(committed_offset=150, high_watermark=100, samples=[(150, 0.0)])

    outcome = evaluate_key_for_cycle(inputs)

    assert outcome.drain.state == KeyState.RESET
    assert outcome.drain.raw_backlog is None
    assert outcome.truncated_flag is True
    assert outcome.is_new_reset_event is True


def test_evaluate_key_for_cycle_does_not_repeat_a_held_truncation_event() -> None:
    inputs = _cycle_inputs(
        committed_offset=150, high_watermark=100, samples=[(150, 0.0)], previously_truncated=True
    )

    outcome = evaluate_key_for_cycle(inputs)

    assert outcome.truncated_flag is True
    assert outcome.is_new_reset_event is False


def test_evaluate_key_for_cycle_flags_backward_movement() -> None:
    inputs = _cycle_inputs(
        committed_offset=50, high_watermark=200, samples=[(100, 0.0), (50, 15.0)]
    )

    outcome = evaluate_key_for_cycle(inputs)

    assert outcome.drain.state == KeyState.RESET
    assert outcome.drain.raw_backlog == 150
    assert outcome.is_new_reset_event is True
    assert outcome.truncated_flag is False
    assert outcome.next_state == KeyState.RESET


def test_an_unavailable_cycle_keeps_the_truncated_flag_and_counts_no_new_truncation() -> None:
    """With no watermark it cannot tell whether a truncation still holds."""
    inputs = _cycle_inputs(
        committed_offset=150, high_watermark=None, samples=[(150, 0.0)], previously_truncated=True
    )

    outcome = evaluate_key_for_cycle(inputs)

    assert outcome.drain.state == KeyState.UNAVAILABLE
    assert outcome.truncated_flag is True
    assert outcome.is_new_reset_event is False
    assert outcome.next_state == KeyState.UNAVAILABLE


def test_a_backward_move_in_an_unavailable_cycle_starts_reset_for_the_next_cycle() -> None:
    """Counted now, and the key is `reset` (not `warmup`) once its watermark is back."""
    inputs = _cycle_inputs(
        committed_offset=50, high_watermark=None, samples=[(100, 0.0), (50, 15.0)]
    )

    outcome = evaluate_key_for_cycle(inputs)

    assert outcome.drain.state == KeyState.UNAVAILABLE
    assert outcome.is_new_reset_event is True
    assert outcome.next_state == KeyState.RESET


def test_evaluate_key_for_cycle_exposes_the_computed_rate() -> None:
    inputs = _cycle_inputs(
        committed_offset=160,
        high_watermark=200,
        samples=[(100, 0.0), (160, 60.0)],
    )

    outcome = evaluate_key_for_cycle(inputs)

    assert outcome.rate == 1.0


def test_evaluate_key_for_cycle_rate_is_none_during_warmup() -> None:
    inputs = _cycle_inputs(committed_offset=100, high_watermark=200, samples=[(100, 0.0)])

    outcome = evaluate_key_for_cycle(inputs)

    assert outcome.rate is None
