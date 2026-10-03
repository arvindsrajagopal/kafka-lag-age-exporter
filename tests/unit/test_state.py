"""Unit tests for group-partition state: ring buffer capacity and admission."""

from __future__ import annotations

from backlog_drain_exporter.engine import KeyState
from backlog_drain_exporter.state import StreamState, ring_buffer_capacity


def test_ring_buffer_capacity_matches_spec_example() -> None:
    assert ring_buffer_capacity(15) == 7


def test_ring_buffer_capacity_formula_general() -> None:
    assert ring_buffer_capacity(5) == 15
    assert ring_buffer_capacity(60) == 4


def test_samples_are_bounded_at_capacity() -> None:
    state = StreamState(max_group_partitions=10, collection_interval_seconds=15)
    state.apply_commit("g", "t", 0, offset=1, coordinator_partition=0)

    for cut_at in range(20):
        state.record_sample("g", "t", 0, cut_at=float(cut_at))

    assert len(state.get("g", "t", 0).samples) == 7  # type: ignore[union-attr]
    assert list(state.get("g", "t", 0).samples)[-1] == (1, 19.0)  # type: ignore[union-attr]


def test_ten_thousand_commits_per_second_for_one_key_stays_bounded() -> None:
    state = StreamState(max_group_partitions=10, collection_interval_seconds=15)

    for offset in range(10_000):
        state.apply_commit("g", "t", 0, offset=offset, coordinator_partition=0)

    assert len(state) == 1
    assert state.get("g", "t", 0).latest_committed_offset == 9_999  # type: ignore[union-attr]
    assert len(state.get("g", "t", 0).samples) == 0  # type: ignore[union-attr]


def test_new_key_rejected_when_capacity_reached() -> None:
    state = StreamState(max_group_partitions=1, collection_interval_seconds=15)
    state.apply_commit("g1", "t", 0, offset=1, coordinator_partition=0)

    state.apply_commit("g2", "t", 0, offset=1, coordinator_partition=0)

    assert len(state) == 1
    assert state.get("g2", "t", 0) is None
    assert state.capacity_rejected_total == 1
    assert state.capacity_exceeded is True


def test_existing_key_keeps_updating_even_when_capacity_reached() -> None:
    state = StreamState(max_group_partitions=1, collection_interval_seconds=15)
    state.apply_commit("g1", "t", 0, offset=1, coordinator_partition=0)
    state.apply_commit("g2", "t", 0, offset=1, coordinator_partition=0)  # rejected

    state.apply_commit("g1", "t", 0, offset=2, coordinator_partition=0)

    assert state.get("g1", "t", 0).latest_committed_offset == 2  # type: ignore[union-attr]
    assert state.capacity_rejected_total == 1


def test_rejected_key_admitted_once_capacity_frees_up() -> None:
    state = StreamState(max_group_partitions=1, collection_interval_seconds=15)
    state.apply_commit("g1", "t", 0, offset=1, coordinator_partition=0)
    state.apply_commit("g2", "t", 0, offset=1, coordinator_partition=0)  # rejected
    assert state.get("g2", "t", 0) is None

    state.delete("g1", "t", 0)
    state.apply_commit("g2", "t", 0, offset=5, coordinator_partition=0)

    assert state.get("g2", "t", 0).latest_committed_offset == 5  # type: ignore[union-attr]
    assert state.capacity_rejected_total == 1
    assert state.capacity_exceeded is True


def test_capacity_exceeded_reflects_current_headroom() -> None:
    state = StreamState(max_group_partitions=2, collection_interval_seconds=15)
    assert state.capacity_exceeded is False

    state.apply_commit("g1", "t", 0, offset=1, coordinator_partition=0)
    assert state.capacity_exceeded is False

    state.apply_commit("g2", "t", 0, offset=1, coordinator_partition=0)
    assert state.capacity_exceeded is True


def test_tombstone_delete_reports_group_topic_emptied_only_when_last_key_gone() -> None:
    state = StreamState(max_group_partitions=10, collection_interval_seconds=15)
    state.apply_commit("g", "t", 0, offset=1, coordinator_partition=0)
    state.apply_commit("g", "t", 1, offset=1, coordinator_partition=0)

    assert state.delete("g", "t", 0) is None
    assert state.delete("g", "t", 1) == ("g", "t")


def test_delete_of_absent_key_reports_nothing() -> None:
    state = StreamState(max_group_partitions=10, collection_interval_seconds=15)

    assert state.delete("g", "t", 0) is None


def test_unknown_topic_key_deleted_after_state_gc_cycles_consecutive_partial_cycles() -> None:
    state = StreamState(max_group_partitions=10, collection_interval_seconds=15, state_gc_cycles=3)
    state.apply_commit("g", "t", 0, offset=1, coordinator_partition=0)

    for _ in range(2):
        emptied = state.note_cycle_outcome(
            complete_failure=False,
            unknown_topic_partitions={("t", 0)},
            answered_topic_partitions=set(),
        )
        assert emptied == []
        assert state.get("g", "t", 0) is not None

    emptied = state.note_cycle_outcome(
        complete_failure=False, unknown_topic_partitions={("t", 0)}, answered_topic_partitions=set()
    )

    assert emptied == [("g", "t")]
    assert state.get("g", "t", 0) is None


def test_complete_failure_cycle_never_advances_gc_count() -> None:
    state = StreamState(max_group_partitions=10, collection_interval_seconds=15, state_gc_cycles=2)
    state.apply_commit("g", "t", 0, offset=1, coordinator_partition=0)

    for _ in range(5):
        emptied = state.note_cycle_outcome(
            complete_failure=True,
            unknown_topic_partitions={("t", 0)},
            answered_topic_partitions=set(),
        )
        assert emptied == []

    assert state.get("g", "t", 0) is not None


def test_a_valid_answer_resets_the_consecutive_count() -> None:
    """Only a valid watermark answer resets the count, not merely "not unknown"."""
    state = StreamState(max_group_partitions=10, collection_interval_seconds=15, state_gc_cycles=2)
    state.apply_commit("g", "t", 0, offset=1, coordinator_partition=0)

    state.note_cycle_outcome(
        complete_failure=False, unknown_topic_partitions={("t", 0)}, answered_topic_partitions=set()
    )
    state.note_cycle_outcome(
        complete_failure=False, unknown_topic_partitions=set(), answered_topic_partitions={("t", 0)}
    )
    emptied = state.note_cycle_outcome(
        complete_failure=False, unknown_topic_partitions={("t", 0)}, answered_topic_partitions=set()
    )

    assert emptied == []
    assert state.get("g", "t", 0) is not None


def test_an_unanswered_cycle_leaves_the_consecutive_count_unchanged() -> None:
    """No watermark answer at all this cycle (e.g. a deadline) neither advances nor resets."""
    state = StreamState(max_group_partitions=10, collection_interval_seconds=15, state_gc_cycles=2)
    state.apply_commit("g", "t", 0, offset=1, coordinator_partition=0)

    state.note_cycle_outcome(
        complete_failure=False, unknown_topic_partitions={("t", 0)}, answered_topic_partitions=set()
    )
    state.note_cycle_outcome(
        complete_failure=False, unknown_topic_partitions=set(), answered_topic_partitions=set()
    )
    emptied = state.note_cycle_outcome(
        complete_failure=False, unknown_topic_partitions={("t", 0)}, answered_topic_partitions=set()
    )

    assert emptied == [("g", "t")]
    assert state.get("g", "t", 0) is None


def test_cut_partition_only_samples_keys_on_that_partition() -> None:
    state = StreamState(max_group_partitions=10, collection_interval_seconds=15)
    state.apply_commit("g1", "t", 0, offset=1, coordinator_partition=0)
    state.apply_commit("g2", "t", 0, offset=1, coordinator_partition=1)

    state.cut_partition(0, cut_at=100.0)

    assert list(state.get("g1", "t", 0).samples) == [(1, 100.0)]  # type: ignore[union-attr]
    assert list(state.get("g2", "t", 0).samples) == []  # type: ignore[union-attr]


def test_cut_partition_follows_a_key_whose_coordinator_partition_changed() -> None:
    """A key re-committed on a different offsets partition moves in the index too."""
    state = StreamState(max_group_partitions=10, collection_interval_seconds=15)
    state.apply_commit("g", "t", 0, offset=1, coordinator_partition=0)
    state.apply_commit("g", "t", 0, offset=2, coordinator_partition=1)

    state.cut_partition(0, cut_at=100.0)
    state.cut_partition(1, cut_at=200.0)

    assert list(state.get("g", "t", 0).samples) == [(2, 200.0)]  # type: ignore[union-attr]


def test_coordinator_partition_clear_keeps_group_topic_counts_accurate() -> None:
    state = StreamState(max_group_partitions=10, collection_interval_seconds=15)
    state.apply_commit("g", "t", 0, offset=1, coordinator_partition=5)

    state.clear_coordinator_partition(5)
    state.apply_commit("g", "t", 0, offset=2, coordinator_partition=5)

    assert state.delete("g", "t", 0) == ("g", "t")


def test_coordinator_partition_clear_reports_only_fully_emptied_group_topics() -> None:
    state = StreamState(max_group_partitions=10, collection_interval_seconds=15)
    state.apply_commit("g1", "t", 0, offset=1, coordinator_partition=5)
    state.apply_commit("g2", "t", 0, offset=1, coordinator_partition=5)
    state.apply_commit("g2", "t", 1, offset=1, coordinator_partition=6)

    emptied = state.clear_coordinator_partition(5)

    assert emptied == [("g1", "t")]
    assert state.get("g2", "t", 1) is not None


def test_snapshot_reflects_current_keys_and_new_keys_default_to_warmup() -> None:
    state = StreamState(max_group_partitions=10, collection_interval_seconds=15)
    state.apply_commit("g", "t", 0, offset=1, coordinator_partition=0)

    ((key, gp_state),) = state.snapshot()

    assert key == ("g", "t", 0)
    assert gp_state.last_state == KeyState.WARMUP


def test_a_stale_or_unavailable_cycle_keeps_a_pending_reset() -> None:
    """A key stays `reset` until its post-reset baseline exists; a stale or unavailable
    cycle says nothing about the rate, so it must not turn a pending reset into warmup."""
    state = StreamState(max_group_partitions=10, collection_interval_seconds=15)
    state.apply_commit("g", "t", 0, offset=5, coordinator_partition=0)
    state.apply_commit("g", "t", 1, offset=5, coordinator_partition=0)
    state.update_last_states({("g", "t", 0): KeyState.RESET, ("g", "t", 1): KeyState.OK})

    for passing_state in (KeyState.STALE, KeyState.UNAVAILABLE):
        state.update_last_states({("g", "t", 0): passing_state, ("g", "t", 1): passing_state})
        assert state.get("g", "t", 0).last_state == KeyState.RESET  # type: ignore[union-attr]
        assert state.get("g", "t", 1).last_state == passing_state  # type: ignore[union-attr]

    state.update_last_states({("g", "t", 0): KeyState.OK})  # the post-reset baseline arrived
    assert state.get("g", "t", 0).last_state == KeyState.OK  # type: ignore[union-attr]


def test_update_last_states_persists_and_skips_deleted_keys() -> None:
    state = StreamState(max_group_partitions=10, collection_interval_seconds=15)
    state.apply_commit("g", "t", 0, offset=1, coordinator_partition=0)
    state.apply_commit("g", "t", 1, offset=1, coordinator_partition=0)
    state.delete("g", "t", 1)

    state.update_last_states({("g", "t", 0): KeyState.OK, ("g", "t", 1): KeyState.OK})

    assert state.get("g", "t", 0).last_state == KeyState.OK  # type: ignore[union-attr]
    assert state.get("g", "t", 1) is None


def test_gc_deletion_only_reports_group_topic_pairs_with_no_remaining_keys() -> None:
    state = StreamState(max_group_partitions=10, collection_interval_seconds=15, state_gc_cycles=1)
    state.apply_commit("g", "t", 0, offset=1, coordinator_partition=0)
    state.apply_commit("g", "t", 1, offset=1, coordinator_partition=0)

    emptied = state.note_cycle_outcome(
        complete_failure=False, unknown_topic_partitions={("t", 0)}, answered_topic_partitions=set()
    )

    assert emptied == []
    assert state.get("g", "t", 0) is None
    assert state.get("g", "t", 1) is not None


def test_decode_error_marks_key_and_counts_the_error() -> None:
    state = StreamState(max_group_partitions=10, collection_interval_seconds=15)
    state.apply_commit("g", "t", 0, offset=1, coordinator_partition=0)

    state.record_decode_error("g", "t", 0)

    assert state.get("g", "t", 0).decode_error is True  # type: ignore[union-attr]
    assert state.decoder_errors_total == 1


def test_decode_error_on_unknown_key_still_counts() -> None:
    state = StreamState(max_group_partitions=10, collection_interval_seconds=15)

    state.record_decode_error("g", "t", 0)

    assert state.get("g", "t", 0) is None
    assert state.decoder_errors_total == 1


def test_apply_commit_clears_decode_error_on_recovery() -> None:
    state = StreamState(max_group_partitions=10, collection_interval_seconds=15)
    state.apply_commit("g", "t", 0, offset=1, coordinator_partition=0)
    state.record_decode_error("g", "t", 0)

    state.apply_commit("g", "t", 0, offset=2, coordinator_partition=0)

    assert state.get("g", "t", 0).decode_error is False  # type: ignore[union-attr]


def test_reset_sample_buffer_keeps_only_the_current_sample() -> None:
    state = StreamState(max_group_partitions=10, collection_interval_seconds=15)
    state.apply_commit("g", "t", 0, offset=1, coordinator_partition=0)
    state.record_sample("g", "t", 0, cut_at=0.0)
    state.record_sample("g", "t", 0, cut_at=100.0)

    state.reset_sample_buffer("g", "t", 0)

    assert list(state.get("g", "t", 0).samples) == [(1, 100.0)]  # type: ignore[union-attr]


def test_offset_reset_total_counts_per_group_topic() -> None:
    state = StreamState(max_group_partitions=10, collection_interval_seconds=15)
    state.apply_commit("g", "t", 0, offset=1, coordinator_partition=0)

    state.record_offset_reset("g", "t")
    state.record_offset_reset("g", "t")

    assert state.offset_reset_total("g", "t") == 2
    assert state.offset_reset_total("g", "other") == 0


def test_offset_reset_total_series_removed_when_group_topic_empties() -> None:
    """The reset counter series is dropped along with the last key of the pair."""
    state = StreamState(max_group_partitions=10, collection_interval_seconds=15)
    state.apply_commit("g", "t", 0, offset=1, coordinator_partition=0)
    state.record_offset_reset("g", "t")

    state.delete("g", "t", 0)

    assert state.offset_reset_total("g", "t") == 0


def test_update_truncated_flags_persists_and_skips_deleted_keys() -> None:
    state = StreamState(max_group_partitions=10, collection_interval_seconds=15)
    state.apply_commit("g", "t", 0, offset=1, coordinator_partition=0)
    state.apply_commit("g", "t", 1, offset=1, coordinator_partition=0)
    state.delete("g", "t", 1)

    state.update_truncated_flags({("g", "t", 0): True, ("g", "t", 1): True})

    assert state.get("g", "t", 0).previously_truncated is True  # type: ignore[union-attr]
    assert state.get("g", "t", 1) is None


def test_drain_emptied_group_topics_collects_from_delete_and_clear_and_gc() -> None:
    """Every source of emptying (tombstone, out-of-range reset, GC) feeds one queue."""
    state = StreamState(max_group_partitions=10, collection_interval_seconds=15, state_gc_cycles=1)
    state.apply_commit("deleted", "t", 0, coordinator_partition=0, offset=1)
    state.apply_commit("cleared", "t", 0, coordinator_partition=5, offset=1)
    state.apply_commit("gced", "t", 0, coordinator_partition=0, offset=1)

    state.delete("deleted", "t", 0)
    state.clear_coordinator_partition(5)
    state.note_cycle_outcome(
        complete_failure=False,
        unknown_topic_partitions={("t", 0)},
        answered_topic_partitions=set(),
    )

    emptied = set(state.drain_emptied_group_topics())

    assert emptied == {("deleted", "t"), ("cleared", "t"), ("gced", "t")}
    assert state.drain_emptied_group_topics() == []
