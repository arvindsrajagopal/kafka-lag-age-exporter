"""Unit tests for multi-cycle reset, fresh-cut and per-cycle age rules.

Split from `test_cycle.py` only to stay under its size cap.
"""

from __future__ import annotations

from typing import Any

from confluent_kafka import KafkaError, KafkaException
from conftest import BarrierAdmin
from cycle_fakes import (
    FakeAdminClient,
    FakeBarrierConsumer,
    bootstrapped_ctx,
    cycle_settings,
    err_future,
    ok_future,
)

from backlog_drain_exporter import cycle
from backlog_drain_exporter.engine import KeyState, LagAgeResult
from backlog_drain_exporter.state import StreamState

_KEY = ("g", "t", 0)


def _transport_error() -> Any:
    return err_future(KafkaException(KafkaError(KafkaError._TRANSPORT)))


def _answer(ctx: cycle.CycleContext, consumer: Any, answers: dict[tuple[str, int], Any]) -> None:
    ctx.admin = BarrierAdmin(consumer, FakeAdminClient(answers))  # type: ignore[assignment]


def _state() -> StreamState:
    return StreamState(max_group_partitions=10, state_gc_cycles=2)


def test_truncation_held_through_an_unavailable_cycle_counts_once() -> None:
    """One event is counted once; a watermark blip in between does not make it new."""
    state = _state()
    state.apply_commit("g", "t", 0, offset=150, coordinator_partition=0)
    consumer = FakeBarrierConsumer({0: (0, 10)})
    ctx = bootstrapped_ctx(consumer, FakeAdminClient({}), state, {0: 10})

    _answer(ctx, consumer, {("t", 0): ok_future(100)})
    assert cycle.run_cycle(ctx).business.keys[_KEY].state == KeyState.RESET
    _answer(ctx, consumer, {("t", 0): _transport_error()})
    assert cycle.run_cycle(ctx).business.keys[_KEY].state == KeyState.UNAVAILABLE
    _answer(ctx, consumer, {("t", 0): ok_future(100)})
    assert cycle.run_cycle(ctx).business.keys[_KEY].state == KeyState.RESET

    assert state.offset_reset_total("g", "t") == 1


def test_a_failed_or_negative_watermark_leaves_the_history_intact() -> None:
    """Only valid answers reach the history: a -1001 would otherwise look like a recreated topic."""
    state = _state()
    state.apply_commit("g", "t", 0, offset=5, coordinator_partition=0)
    consumer = FakeBarrierConsumer({0: (0, 10)})
    ctx = bootstrapped_ctx(consumer, FakeAdminClient({}), state, {0: 10})
    _answer(ctx, consumer, {("t", 0): ok_future(10)})
    cycle.run_cycle(ctx)
    history = state.watermark_history("t", 0)
    assert history is not None
    before = (list(history.watermarks), list(history.seen), history.started_at)

    for answer in (ok_future(-1001), _transport_error()):
        _answer(ctx, consumer, {("t", 0): answer})
        assert cycle.run_cycle(ctx).business.keys[_KEY].state == KeyState.UNAVAILABLE
        after = state.watermark_history("t", 0)
        assert after is not None
        assert (list(after.watermarks), list(after.seen), after.started_at) == before


def test_an_unknown_topic_answer_drops_the_history_so_a_recreated_topic_starts_anew() -> None:
    """The recreated topic may already be past the old high watermark, which no decrease reveals."""
    state = _state()
    state.apply_commit("g", "t", 0, offset=5, coordinator_partition=0)
    consumer = FakeBarrierConsumer({0: (0, 10)})
    ctx = bootstrapped_ctx(consumer, FakeAdminClient({}), state, {0: 10})
    _answer(ctx, consumer, {("t", 0): ok_future(1000)})
    cycle.run_cycle(ctx)
    unknown = err_future(KafkaException(KafkaError(KafkaError.UNKNOWN_TOPIC_OR_PART)))

    _answer(ctx, consumer, {("t", 0): unknown})
    cycle.run_cycle(ctx)
    assert state.watermark_history("t", 0) is None

    _answer(ctx, consumer, {("t", 0): ok_future(1500)})
    cycle.run_cycle(ctx)
    history = state.watermark_history("t", 0)
    assert history is not None and list(history.watermarks) == [1500]


def test_key_created_after_its_cut_is_stale_and_not_queried() -> None:
    """A key with no fresh cut is `stale`, so its topic's aggregate lag is omitted."""
    state = _state()
    state.apply_commit("g", "t", 0, offset=5, coordinator_partition=0)
    consumer = FakeBarrierConsumer({0: (0, 10)})
    ctx = bootstrapped_ctx(consumer, FakeAdminClient({("t", 0): ok_future(10)}), state, {0: 10})
    original_cut = state.cut_partition

    def cut_then_new_commit(partition: int) -> None:
        original_cut(partition)
        state.apply_commit("g", "t", 1, offset=5, coordinator_partition=0)  # poll thread, racing

    state.cut_partition = cut_then_new_commit  # type: ignore[method-assign,assignment]

    result = cycle.run_cycle(ctx)  # ("t", 1) has no scripted answer: querying it would raise

    assert result.outcome is cycle.CycleOutcome.SUCCESS
    assert result.business.keys[("g", "t", 1)].state == KeyState.STALE
    assert result.business.keys[_KEY].raw_backlog == 5
    assert result.business.topics[("g", "t")].offset_lag is None


def test_a_pair_emptied_by_gc_leaves_the_cycle_result() -> None:
    """Once its last key is deleted, a pair's series (reset counter included) go too."""
    state = _state()
    state.apply_commit("g", "t", 0, offset=5, coordinator_partition=0)
    state.apply_commit("g", "healthy", 0, offset=5, coordinator_partition=0)
    state.record_offset_reset("g", "t")
    consumer = FakeBarrierConsumer({0: (0, 5)})
    unknown = err_future(KafkaException(KafkaError(KafkaError.UNKNOWN_TOPIC_OR_PART)))
    ctx = bootstrapped_ctx(consumer, FakeAdminClient({}), state, {0: 5})
    _answer(ctx, consumer, {("t", 0): unknown, ("healthy", 0): ok_future(5)})

    cycle.run_cycle(ctx)
    result = cycle.run_cycle(ctx)

    assert state.get("g", "t", 0) is None
    assert _KEY not in result.business.keys
    assert ("g", "t") not in result.business.topics
    assert ("g", "healthy") in result.business.topics


def test_an_internal_error_publishes_every_known_key_as_stale() -> None:
    """The state series stays present during any complete failure: with no fresh
    evaluation this cycle, `stale` is each key's state. No values are published."""
    state = _state()
    state.apply_commit("g", "t", 0, offset=5, coordinator_partition=0)
    state.apply_commit("g", "u", 3, offset=9, coordinator_partition=1)
    consumer = FakeBarrierConsumer({}, raises=ValueError("unexpected"))
    ctx = bootstrapped_ctx(consumer, FakeAdminClient({}), state, {0: 0, 1: 0})
    ctx.cycle_state.bootstrap_complete = True  # as after an earlier successful barrier
    publisher = cycle.Publisher(
        fail_closed=True, snapshot_grace_seconds=0, collection_interval_seconds=15
    )

    result = cycle.run_cycle(ctx)
    publisher.publish(result)

    assert result.outcome is cycle.CycleOutcome.FAILURE
    stale = LagAgeResult(KeyState.STALE, None, None, False)
    published = publisher.business
    assert published is not None
    assert published.keys == {("g", "t", 0): stale, ("g", "u", 3): stale}
    assert published.topics == {}


def test_an_internal_error_that_also_breaks_the_state_read_still_returns_a_failure() -> None:
    state = _state()
    consumer = FakeBarrierConsumer({}, raises=ValueError("unexpected"))
    ctx = bootstrapped_ctx(consumer, FakeAdminClient({}), state, {0: 0})

    def broken_snapshot() -> list[object]:
        raise RuntimeError("state unreadable")

    state.snapshot = broken_snapshot  # type: ignore[method-assign,assignment]

    result = cycle.run_cycle(ctx)

    assert result.outcome is cycle.CycleOutcome.FAILURE
    assert result.business.keys == {}


def test_ages_are_fixed_at_cycle_completion_over_valid_pairs() -> None:
    """Both ages are `cycle_completed_at` minus the oldest input used by a valid pair."""
    state = _state()
    state.apply_commit("g", "t", 0, offset=5, coordinator_partition=0)
    consumer = FakeBarrierConsumer({0: (0, 10)})
    ctx = bootstrapped_ctx(consumer, FakeAdminClient({("t", 0): ok_future(10)}), state, {0: 10})
    ctx.settings = cycle_settings(diagnostic_metrics_enabled=True)

    result = cycle.run_cycle(ctx)

    diag = result.business.diagnostics[_KEY]
    assert diag.watermark_observed is not None
    ages = ctx.cycle_state
    assert ages.max_committed_offset_age_seconds == result.completed_at - diag.offsets_valid_as_of
    assert ages.max_watermark_age_seconds == result.completed_at - diag.watermark_observed[0]


def test_ages_are_zero_when_no_pair_is_valid_even_if_a_watermark_answered() -> None:
    """Empty values: a truncated key's watermark answered, but it is not a valid pair."""
    state = _state()
    state.apply_commit("g", "t", 0, offset=150, coordinator_partition=0)
    consumer = FakeBarrierConsumer({0: (0, 10)})
    ctx = bootstrapped_ctx(consumer, FakeAdminClient({("t", 0): ok_future(100)}), state, {0: 10})

    cycle.run_cycle(ctx)

    assert ctx.cycle_state.max_committed_offset_age_seconds == 0.0
    assert ctx.cycle_state.max_watermark_age_seconds == 0.0
