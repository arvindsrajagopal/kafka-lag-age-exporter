"""Unit tests for the committed-offset view's freshness stamp under open transactions."""

from __future__ import annotations

from conftest import BarrierAdmin
from cycle_fakes import FakeAdminClient, FakeBarrierConsumer, make_ctx, ok_future
from hypothesis import given, settings
from hypothesis import strategies as st

from kafka_lag_age_exporter import barrier, cycle
from kafka_lag_age_exporter.clock import ClockReading
from kafka_lag_age_exporter.engine import KeyState
from kafka_lag_age_exporter.state import StreamState

_KEY = ("g", "t", 0)
_INTERVAL = 15.0  # MAX_PAIR_SKEW_SECONDS is 30 in the cycle test settings


class _Clock:
    def __init__(self, start: float = 1000.0) -> None:
        self.value = start

    def __call__(self) -> float:
        return self.value

    def reading(self) -> ClockReading:
        return ClockReading(self.value, self.value)


def _barrier(
    barrier_state: barrier.BarrierState,
    clock: _Clock,
    *,
    applied: int,
    lso: int,
    end: int,
    low: int = 0,
    fail: bool = False,
) -> barrier.BarrierResult:
    """One barrier on partition 0 whose answers are `low`, LSO `lso` and end offset `end`."""
    source = FakeBarrierConsumer({0: (low, lso)})
    admin = BarrierAdmin(source, ends={0: end}, end_failures={0} if fail else set())
    return barrier.run_barrier(
        admin,  # type: ignore[arg-type]
        StreamState(),
        {0: applied},
        barrier_state,
        timeout_seconds=0.05,
        monotonic=clock,
    )


@settings(max_examples=200, deadline=None)
@given(
    st.lists(
        st.tuples(st.integers(0, 5), st.integers(0, 3), st.integers(0, 3), st.booleans()),
        min_size=1,
        max_size=30,
    )
)
def test_stamp_matches_the_query_time_rule_when_the_end_is_always_applied(
    steps: list[tuple[int, int, int, bool]],
) -> None:
    """Healthy and idle traces: when the barrier passes, the end offset is already applied."""
    clock, barrier_state = _Clock(), barrier.BarrierState()
    applied, expected = 0, None
    for advance, end_gap, lso_gap, fail in steps:
        applied += advance
        end = max(0, applied - end_gap)
        lso = max(0, end - lso_gap)
        result = _barrier(barrier_state, clock, applied=applied, lso=lso, end=end, fail=fail)
        if not fail:
            assert result.passed_partitions == frozenset({0})
            expected = clock.value
        assert barrier_state.offsets_valid_as_of.get(0) == expected
        clock.value += _INTERVAL


def test_an_empty_partition_below_its_low_watermark_is_still_stamped() -> None:
    """A reset's placeholder position below `low` counts as `low`: nothing below it exists."""
    clock, barrier_state = _Clock(), barrier.BarrierState()

    _barrier(barrier_state, clock, applied=0, lso=100, end=100, low=100)

    assert barrier_state.offsets_valid_as_of == {0: 1000.0}


def test_a_hung_transaction_freezes_the_stamp_until_the_abort_is_applied() -> None:
    clock, barrier_state = _Clock(), barrier.BarrierState()
    _barrier(barrier_state, clock, applied=10, lso=10, end=10)
    stamps = []
    for _ in range(5):  # the transaction opens: the end stays above the applied position
        clock.value += _INTERVAL
        _barrier(barrier_state, clock, applied=10, lso=10, end=12)
        stamps.append(barrier_state.offsets_valid_as_of[0])
    clock.value += _INTERVAL

    _barrier(barrier_state, clock, applied=13, lso=13, end=13)  # the abort marker is applied

    assert stamps == [1000.0] * 5  # all of the previous cycle's records were applied
    assert barrier_state.offsets_valid_as_of == {0: clock.value}


def test_overlapping_short_transactions_keep_the_previous_query_time() -> None:
    clock, barrier_state = _Clock(), barrier.BarrierState()
    _barrier(barrier_state, clock, applied=10, lso=10, end=10)
    for cycle_number in range(1, 6):
        previous_query = clock.value
        clock.value += _INTERVAL
        applied = 10 + 10 * cycle_number  # past the previous end, short of this one
        _barrier(barrier_state, clock, applied=applied, lso=applied, end=applied + 2)

        assert barrier_state.offsets_valid_as_of == {0: previous_query}


def test_a_previous_answer_counts_even_when_that_cycle_did_not_pass() -> None:
    """The previous end is the last one answered, so a timed-out cycle still bounds the view."""
    clock, barrier_state = _Clock(), barrier.BarrierState()
    _barrier(barrier_state, clock, applied=10, lso=10, end=10)
    clock.value += _INTERVAL
    timed_out = _barrier(barrier_state, clock, applied=10, lso=20, end=20)
    answered_at = clock.value
    clock.value += _INTERVAL

    _barrier(barrier_state, clock, applied=20, lso=20, end=22)

    assert timed_out.timed_out_partitions == frozenset({0})
    assert barrier_state.offsets_valid_as_of == {0: answered_at}


def test_an_unanswered_cycle_is_skipped_for_the_last_answered_one() -> None:
    clock, barrier_state = _Clock(), barrier.BarrierState()
    _barrier(barrier_state, clock, applied=10, lso=10, end=10)
    clock.value += _INTERVAL
    _barrier(barrier_state, clock, applied=10, lso=10, end=20)  # stamped 1000 again
    answered_at = clock.value
    clock.value += _INTERVAL
    _barrier(barrier_state, clock, applied=10, lso=10, end=20, fail=True)
    clock.value += _INTERVAL

    _barrier(barrier_state, clock, applied=20, lso=20, end=22)

    assert barrier_state.offsets_valid_as_of == {0: answered_at}


def test_an_open_transaction_at_the_first_barrier_leaves_no_stamp_but_bootstraps() -> None:
    clock, barrier_state = _Clock(), barrier.BarrierState()

    result = _barrier(barrier_state, clock, applied=10, lso=10, end=12)

    assert result.passed_partitions == frozenset({0})
    assert result.bootstrap_complete is True
    assert barrier_state.offsets_valid_as_of == {}


def test_view_behind_is_zero_when_healthy_grows_while_behind_and_clears_on_recovery() -> None:
    clock, barrier_state = _Clock(), barrier.BarrierState()
    _barrier(barrier_state, clock, applied=10, lso=10, end=10)
    healthy = barrier_state.last_max_view_behind
    behind = []
    for _ in range(3):  # a hung transaction: the stamp stays at 1000
        clock.value += _INTERVAL
        _barrier(barrier_state, clock, applied=10, lso=10, end=12)
        behind.append(barrier_state.last_max_view_behind)
    clock.value += _INTERVAL

    _barrier(barrier_state, clock, applied=13, lso=13, end=13)

    assert healthy == 0.0
    assert behind == [15.0, 30.0, 45.0]
    assert barrier_state.last_max_view_behind == 0.0


def test_view_behind_compares_the_position_floored_at_low_like_the_stamp() -> None:
    clock, barrier_state = _Clock(), barrier.BarrierState()

    _barrier(barrier_state, clock, applied=0, lso=100, end=100, low=100)

    assert barrier_state.last_max_view_behind == 0.0


def test_view_behind_of_a_never_stamped_partition_counts_from_bootstrap_start() -> None:
    clock, barrier_state = _Clock(), barrier.BarrierState(bootstrap_started_at=990.0)

    _barrier(barrier_state, clock, applied=10, lso=10, end=12)

    assert barrier_state.offsets_valid_as_of == {}
    assert barrier_state.last_max_view_behind == 10.0


def test_view_behind_is_zero_when_no_partition_was_answered() -> None:
    clock, barrier_state = _Clock(), barrier.BarrierState()
    _barrier(barrier_state, clock, applied=10, lso=10, end=12)
    clock.value += _INTERVAL

    _barrier(barrier_state, clock, applied=10, lso=10, end=12, fail=True)

    assert barrier_state.last_max_view_behind == 0.0


def _cycle(ctx: cycle.CycleContext, clock: _Clock, applied: int, end: int) -> cycle.CycleResult:
    """Run one cycle at `clock`; partition 0's LSO is `applied`, the key's watermark 50."""
    ctx.applied_position[0] = applied
    watermarks = FakeAdminClient({("t", 0): ok_future(50)})
    ctx.admin = BarrierAdmin(FakeBarrierConsumer({0: (0, applied)}), watermarks, ends={0: end})
    result = cycle.run_cycle(ctx, monotonic=clock, now=clock.reading)
    clock.value += _INTERVAL
    return result


def _ctx() -> cycle.CycleContext:
    state = StreamState(max_group_partitions=10)
    state.apply_commit(*_KEY, offset=5, coordinator_partition=0)
    return make_ctx(FakeBarrierConsumer({0: (0, 0)}), FakeAdminClient({}), state, {0: 0})


def test_a_hung_transaction_makes_keys_stale_after_the_pair_skew_and_abort_recovers() -> None:
    clock, ctx = _Clock(), _ctx()
    _cycle(ctx, clock, applied=10, end=10)
    states = [_cycle(ctx, clock, applied=10, end=12).business.keys[_KEY].state for _ in range(4)]

    recovered = _cycle(ctx, clock, applied=13, end=13)

    # The view stays at 1000: valid at skew 15 and 30, stale past MAX_PAIR_SKEW_SECONDS.
    assert [s == KeyState.STALE for s in states] == [False, False, True, True]
    assert recovered.business.keys[_KEY].state != KeyState.STALE


def test_overlapping_short_transactions_never_make_keys_stale() -> None:
    clock, ctx = _Clock(), _ctx()
    _cycle(ctx, clock, applied=10, end=10)

    results = [_cycle(ctx, clock, applied=10 * n, end=10 * n + 2) for n in range(2, 8)]

    assert all(r.business.keys[_KEY].state != KeyState.STALE for r in results)


def test_an_open_transaction_at_the_first_cycle_is_stale_and_does_not_block_readiness() -> None:
    clock, ctx = _Clock(), _ctx()
    publisher = cycle.Publisher(
        fail_closed=True, snapshot_grace_seconds=0, collection_interval_seconds=15
    )

    result = _cycle(ctx, clock, applied=10, end=12)
    publisher.publish(result)

    assert result.business.keys[_KEY].state == KeyState.STALE
    assert result.bootstrap_complete is True
    assert result.outcome is cycle.CycleOutcome.SUCCESS
    assert publisher.is_ready(result.completed_at) is True
    assert ctx.cycle_state.max_committed_offset_age_seconds == 0.0
