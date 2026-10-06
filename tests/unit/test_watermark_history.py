"""Unit and property tests for the per-topic-partition watermark history in `state.py`."""

from __future__ import annotations

from itertools import pairwise

from hypothesis import given, settings
from hypothesis import strategies as st

from backlog_drain_exporter.config import lag_age_history_entry_bound
from backlog_drain_exporter.state import HistoryLimits, StreamState, WatermarkHistory

_DEFAULTS = HistoryLimits()
_SMALL = HistoryLimits(fine_history_seconds=60, coarse_step_seconds=30, max_history_seconds=300)


def _entries(history: WatermarkHistory) -> list[tuple[int, float]]:
    return list(zip(history.watermarks, history.seen, strict=True))


def _newest_at_or_below(entries: list[tuple[int, float]], committed: int) -> float | None:
    seen = [s for watermark, s in entries if watermark <= committed]
    return seen[-1] if seen else None


def test_first_observation_starts_the_history() -> None:
    history = WatermarkHistory(1000, 10.0)

    assert _entries(history) == [(1000, 10.0)]
    assert history.started_at == 10.0


def test_a_new_watermark_appends_an_entry() -> None:
    history = WatermarkHistory(1000, 0.0)

    added = history.observe(1100, 15.0, _DEFAULTS)

    assert added == 1
    assert _entries(history) == [(1000, 0.0), (1100, 15.0)]


def test_an_unchanged_watermark_moves_the_newest_entry_forward() -> None:
    # Idle at 1000 from 09:00 to 10:00:00, then advancing: the 1000 entry is last seen at
    # 10:00:00, so a group at 1050 is about 45 s behind at 10:00:45, not about 1 h.
    nine, ten = 9 * 3600.0, 10 * 3600.0
    history = WatermarkHistory(1000, nine)
    t = nine
    while t < ten:
        t += 15
        assert history.observe(1000, t, _DEFAULTS) == 0
    for watermark, at in ((1100, ten + 15), (1200, ten + 30), (1300, ten + 45)):
        history.observe(watermark, at, _DEFAULTS)

    assert _entries(history) == [(1000, ten), (1100, ten + 15), (1200, ten + 30), (1300, ten + 45)]
    assert history.started_at == nine
    assert ten + 45 - _newest_at_or_below(_entries(history), 1050) == 45  # type: ignore[operator]


def test_a_lower_watermark_restarts_the_history() -> None:
    history = WatermarkHistory(1000, 0.0)
    history.observe(1100, 15.0, _DEFAULTS)

    added = history.observe(5, 30.0, _DEFAULTS)

    assert added == -1
    assert _entries(history) == [(5, 30.0)]
    assert history.started_at == 30.0


def test_the_fine_history_keeps_every_cycle() -> None:
    history = WatermarkHistory(0, 0.0)
    for cycle in range(1, 241):
        history.observe(cycle, cycle * 15.0, _DEFAULTS)

    assert len(history) == 241  # one hour at 15 s, both ends included


def test_a_busy_partition_stays_within_the_entry_bound_and_reaches_the_maximum() -> None:
    history = WatermarkHistory(0, 0.0)
    for cycle in range(1, 13 * 240):  # 13 h at 15 s
        history.observe(cycle, cycle * 15.0, _DEFAULTS)
    newest = history.seen[-1]

    assert len(history) <= lag_age_history_entry_bound(15, 3600, 900, 43200)
    assert history.seen[0] <= newest - 43200  # the newest entry beyond the maximum is kept
    assert history.seen[1] >= newest - 43200  # every older one is dropped
    seen = list(history.seen)
    for i in range(1, len(seen) - 1):
        if seen[i] < newest - 3600:  # an older entry, including one next to the fine history
            assert seen[i + 1] - seen[i - 1] > 900  # nothing left that could still be thinned


def test_an_older_entry_is_thinned_even_when_its_newer_neighbour_is_still_fine() -> None:
    history = WatermarkHistory(0, 0.0)
    history.observe(1, 10.0, _SMALL)
    history.observe(2, 20.0, _SMALL)  # neighbours 0 and 20 are within one 30 s step
    history.observe(3, 75.0, _SMALL)  # fine history now starts at 15: entry 10 is older

    assert _entries(history) == [(0, 0.0), (2, 20.0), (3, 75.0)]


def test_expiry_and_thinning_in_one_observation_keep_the_cursor_consistent() -> None:
    history = WatermarkHistory(0, 0.0)
    for at in (100.0, 110.0, 120.0, 130.0):
        history.observe(int(at), at, _SMALL)

    # 110 and 120 thin away, then 0 and 100 expire, keeping 130 as the newest beyond 300 s.
    history.observe(500, 500.0, _SMALL)
    assert _entries(history) == [(130, 130.0), (500, 500.0)]

    history.observe(501, 510.0, _SMALL)
    assert _entries(history) == [(130, 130.0), (500, 500.0), (501, 510.0)]


def test_the_oldest_entry_is_never_thinned_within_the_maximum() -> None:
    history = WatermarkHistory(7, 0.0)
    for cycle in range(1, 6 * 240):  # 6 h
        history.observe(7 + cycle, cycle * 15.0, _DEFAULTS)

    assert _entries(history)[0] == (7, 0.0)


@settings(max_examples=200, deadline=None)
@given(
    steps=st.lists(
        st.tuples(st.floats(min_value=1, max_value=40), st.integers(min_value=0, max_value=3)),
        min_size=1,
        max_size=120,
    )
)
def test_thinning_never_reads_low_and_reads_high_by_at_most_one_step(
    steps: list[tuple[float, int]],
) -> None:
    history = WatermarkHistory(0, 0.0)
    full: list[tuple[int, float]] = [(0, 0.0)]  # every observation, same last-seen rule
    t, watermark = 0.0, 0
    for gap, growth in steps:
        t += gap
        watermark += growth
        history.observe(watermark, t, _SMALL)
        if watermark == full[-1][0]:
            full[-1] = (watermark, t)
        else:
            full.append((watermark, t))

        entries = _entries(history)
        assert len(history) <= lag_age_history_entry_bound(1, 60, 30, 300)
        assert all(a[0] < b[0] and a[1] < b[1] for a, b in pairwise(entries))
        for committed in {w for w, _ in full}:
            expected = _newest_at_or_below(full, committed)
            if expected is None or expected < t - 300:
                continue
            got = _newest_at_or_below(entries, committed)
            assert got is not None
            if expected >= t - 60:
                assert got == expected
            else:
                assert expected - 30 <= got <= expected


def test_state_keeps_history_only_for_monitored_topic_partitions() -> None:
    state = StreamState(history_limits=_DEFAULTS)

    state.observe_watermark("orders", 0, 100, 1.0)
    assert state.watermark_history("orders", 0) is None

    state.apply_commit("g1", "orders", 0, 50, coordinator_partition=3)
    state.observe_watermark("orders", 0, 100, 2.0)
    state.observe_watermark("orders", 0, 110, 17.0)

    history = state.watermark_history("orders", 0)
    assert history is not None
    assert _entries(history) == [(100, 2.0), (110, 17.0)]
    assert state.watermark_history_entries == 2


def test_commits_replayed_at_startup_never_add_history_entries() -> None:
    """Entries come only from watermark results, never from records the stream applies."""
    state = StreamState()
    for offset in range(1_000):  # a replay of __consumer_offsets: many commits, no watermark yet
        state.apply_commit("g", "orders", offset % 4, offset, coordinator_partition=offset % 3)
    for partition in range(3):
        state.cut_partition(partition)

    assert all(state.watermark_history("orders", p) is None for p in range(4))
    assert state.watermark_history_entries == 0

    state.observe_watermark("orders", 0, 2_000, 5.0)  # the first watermark result starts one
    assert state.watermark_history_entries == 1


def test_forgetting_a_history_starts_a_new_one_at_the_next_observation() -> None:
    state = StreamState()
    state.apply_commit("g", "orders", 0, 5, coordinator_partition=4)
    state.observe_watermark("orders", 0, 1000, 1.0)
    state.observe_watermark("orders", 0, 1100, 16.0)

    state.forget_watermark_history("orders", 0)  # e.g. the topic was deleted
    assert state.watermark_history("orders", 0) is None
    assert state.watermark_history_entries == 0

    history = state.observe_watermark("orders", 0, 1500, 61.0)  # recreated, already past 1100
    assert history is not None
    assert (list(history.watermarks), history.started_at) == ([1500], 61.0)
    assert state.watermark_history_entries == 1
    state.forget_watermark_history("orders", 7)  # nothing to forget: no error


def test_history_is_deleted_with_the_last_key_on_its_topic_partition() -> None:
    state = StreamState()
    state.apply_commit("g1", "orders", 0, 50, coordinator_partition=3)
    state.apply_commit("g2", "orders", 0, 60, coordinator_partition=7)
    state.observe_watermark("orders", 0, 100, 1.0)

    state.delete("g1", "orders", 0)
    assert state.watermark_history("orders", 0) is not None

    state.delete("g2", "orders", 0)
    assert state.watermark_history("orders", 0) is None
    assert state.watermark_history_entries == 0


def test_history_is_deleted_when_gc_removes_the_last_key() -> None:
    state = StreamState(state_gc_cycles=2)
    state.apply_commit("g1", "gone", 0, 5, coordinator_partition=1)
    state.observe_watermark("gone", 0, 10, 1.0)

    for _ in range(2):
        state.note_cycle_outcome(
            complete_failure=False,
            unknown_topic_partitions={("gone", 0)},
            answered_topic_partitions=set(),
        )

    assert state.watermark_history("gone", 0) is None
    assert state.watermark_history_entries == 0


def test_history_is_deleted_when_its_coordinator_partition_is_cleared() -> None:
    state = StreamState()
    state.apply_commit("g1", "orders", 2, 5, coordinator_partition=4)
    state.observe_watermark("orders", 2, 10, 1.0)

    state.clear_coordinator_partition(4)

    assert state.watermark_history("orders", 2) is None
    assert state.watermark_history_entries == 0


def test_a_reappearing_key_starts_a_new_history() -> None:
    state = StreamState()
    state.apply_commit("g1", "orders", 0, 5, coordinator_partition=4)
    state.observe_watermark("orders", 0, 10, 1.0)
    state.delete("g1", "orders", 0)

    state.apply_commit("g1", "orders", 0, 5, coordinator_partition=4)
    state.observe_watermark("orders", 0, 12, 99.0)

    history = state.watermark_history("orders", 0)
    assert history is not None
    assert history.started_at == 99.0
    assert _entries(history) == [(12, 99.0)]
