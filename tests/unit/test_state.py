"""Unit tests for group-partition state: cuts, admission, capacity, and GC."""

from __future__ import annotations

from backlog_drain_exporter.state import StreamState


def test_a_new_key_has_no_cut_until_its_partition_passes_the_barrier() -> None:
    state = StreamState(max_group_partitions=10)
    state.apply_commit("g", "t", 0, offset=1, coordinator_partition=0)

    assert state.get("g", "t", 0).cut_offset is None  # type: ignore[union-attr]
    state.cut_partition(0)
    assert state.get("g", "t", 0).cut_offset == 1  # type: ignore[union-attr]


def test_ten_thousand_commits_per_second_for_one_key_stays_one_value() -> None:
    state = StreamState(max_group_partitions=10)

    for offset in range(10_000):
        state.apply_commit("g", "t", 0, offset=offset, coordinator_partition=0)
    state.cut_partition(0)

    assert len(state) == 1
    gp_state = state.get("g", "t", 0)
    assert gp_state is not None
    assert (gp_state.latest_committed_offset, gp_state.cut_offset) == (9_999, 9_999)


def test_new_key_rejected_when_capacity_reached() -> None:
    state = StreamState(max_group_partitions=1)
    state.apply_commit("g1", "t", 0, offset=1, coordinator_partition=0)

    state.apply_commit("g2", "t", 0, offset=1, coordinator_partition=0)

    assert len(state) == 1
    assert state.get("g2", "t", 0) is None
    assert state.capacity_rejected_total == 1
    assert state.capacity_exceeded is True


def test_existing_key_keeps_updating_even_when_capacity_reached() -> None:
    state = StreamState(max_group_partitions=1)
    state.apply_commit("g1", "t", 0, offset=1, coordinator_partition=0)
    state.apply_commit("g2", "t", 0, offset=1, coordinator_partition=0)  # rejected

    state.apply_commit("g1", "t", 0, offset=2, coordinator_partition=0)

    assert state.get("g1", "t", 0).latest_committed_offset == 2  # type: ignore[union-attr]
    assert state.capacity_rejected_total == 1


def test_rejected_key_admitted_once_capacity_frees_up() -> None:
    state = StreamState(max_group_partitions=1)
    state.apply_commit("g1", "t", 0, offset=1, coordinator_partition=0)
    state.apply_commit("g2", "t", 0, offset=1, coordinator_partition=0)  # rejected
    assert state.get("g2", "t", 0) is None

    state.delete("g1", "t", 0)
    state.apply_commit("g2", "t", 0, offset=5, coordinator_partition=0)

    assert state.get("g2", "t", 0).latest_committed_offset == 5  # type: ignore[union-attr]
    assert state.capacity_rejected_total == 1
    assert state.capacity_exceeded is True


def test_capacity_exceeded_reflects_current_headroom() -> None:
    state = StreamState(max_group_partitions=2)
    assert state.capacity_exceeded is False

    state.apply_commit("g1", "t", 0, offset=1, coordinator_partition=0)
    assert state.capacity_exceeded is False

    state.apply_commit("g2", "t", 0, offset=1, coordinator_partition=0)
    assert state.capacity_exceeded is True


def test_tombstone_delete_reports_group_topic_emptied_only_when_last_key_gone() -> None:
    state = StreamState(max_group_partitions=10)
    state.apply_commit("g", "t", 0, offset=1, coordinator_partition=0)
    state.apply_commit("g", "t", 1, offset=1, coordinator_partition=0)

    assert state.delete("g", "t", 0) is None
    assert state.delete("g", "t", 1) == ("g", "t")


def test_delete_of_absent_key_reports_nothing() -> None:
    state = StreamState(max_group_partitions=10)

    assert state.delete("g", "t", 0) is None


def test_unknown_topic_key_deleted_after_state_gc_cycles_consecutive_partial_cycles() -> None:
    state = StreamState(max_group_partitions=10, state_gc_cycles=3)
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
    state = StreamState(max_group_partitions=10, state_gc_cycles=2)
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
    state = StreamState(max_group_partitions=10, state_gc_cycles=2)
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
    state = StreamState(max_group_partitions=10, state_gc_cycles=2)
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


def test_cut_partition_only_cuts_keys_on_that_partition() -> None:
    state = StreamState(max_group_partitions=10)
    state.apply_commit("g1", "t", 0, offset=1, coordinator_partition=0)
    state.apply_commit("g2", "t", 0, offset=1, coordinator_partition=1)

    state.cut_partition(0)

    assert state.get("g1", "t", 0).cut_offset == 1  # type: ignore[union-attr]
    assert state.get("g2", "t", 0).cut_offset is None  # type: ignore[union-attr]


def test_cut_partition_follows_a_key_whose_coordinator_partition_changed() -> None:
    """A key re-committed on a different offsets partition moves in the index too."""
    state = StreamState(max_group_partitions=10)
    state.apply_commit("g", "t", 0, offset=1, coordinator_partition=0)
    state.apply_commit("g", "t", 0, offset=2, coordinator_partition=1)

    state.cut_partition(0)
    assert state.get("g", "t", 0).cut_offset is None  # type: ignore[union-attr]
    state.cut_partition(1)
    assert state.get("g", "t", 0).cut_offset == 2  # type: ignore[union-attr]


def test_coordinator_partition_clear_keeps_group_topic_counts_accurate() -> None:
    state = StreamState(max_group_partitions=10)
    state.apply_commit("g", "t", 0, offset=1, coordinator_partition=5)

    state.clear_coordinator_partition(5)
    state.apply_commit("g", "t", 0, offset=2, coordinator_partition=5)

    assert state.delete("g", "t", 0) == ("g", "t")


def test_coordinator_partition_clear_reports_only_fully_emptied_group_topics() -> None:
    state = StreamState(max_group_partitions=10)
    state.apply_commit("g1", "t", 0, offset=1, coordinator_partition=5)
    state.apply_commit("g2", "t", 0, offset=1, coordinator_partition=5)
    state.apply_commit("g2", "t", 1, offset=1, coordinator_partition=6)

    emptied = state.clear_coordinator_partition(5)

    assert emptied == [("g1", "t")]
    assert state.get("g2", "t", 1) is not None


def test_snapshot_reflects_current_keys() -> None:
    state = StreamState(max_group_partitions=10)
    state.apply_commit("g", "t", 0, offset=1, coordinator_partition=0)

    ((key, gp_state),) = state.snapshot()

    assert key == ("g", "t", 0)
    assert gp_state.latest_committed_offset == 1


def test_gc_deletion_only_reports_group_topic_pairs_with_no_remaining_keys() -> None:
    state = StreamState(max_group_partitions=10, state_gc_cycles=1)
    state.apply_commit("g", "t", 0, offset=1, coordinator_partition=0)
    state.apply_commit("g", "t", 1, offset=1, coordinator_partition=0)

    emptied = state.note_cycle_outcome(
        complete_failure=False, unknown_topic_partitions={("t", 0)}, answered_topic_partitions=set()
    )

    assert emptied == []
    assert state.get("g", "t", 0) is None
    assert state.get("g", "t", 1) is not None


def test_decode_error_marks_key_and_counts_the_error() -> None:
    state = StreamState(max_group_partitions=10)
    state.apply_commit("g", "t", 0, offset=1, coordinator_partition=0)

    state.record_decode_error("g", "t", 0)

    assert state.get("g", "t", 0).decode_error is True  # type: ignore[union-attr]
    assert state.decoder_errors_total == 1


def test_decode_error_on_unknown_key_still_counts() -> None:
    state = StreamState(max_group_partitions=10)

    state.record_decode_error("g", "t", 0)

    assert state.get("g", "t", 0) is None
    assert state.decoder_errors_total == 1


def test_apply_commit_clears_decode_error_on_recovery() -> None:
    state = StreamState(max_group_partitions=10)
    state.apply_commit("g", "t", 0, offset=1, coordinator_partition=0)
    state.record_decode_error("g", "t", 0)

    state.apply_commit("g", "t", 0, offset=2, coordinator_partition=0)

    assert state.get("g", "t", 0).decode_error is False  # type: ignore[union-attr]


def test_a_commit_that_lowers_the_offset_counts_one_reset() -> None:
    state = StreamState(max_group_partitions=10)
    state.apply_commit("g", "t", 0, offset=100, coordinator_partition=0)
    state.apply_commit("g", "t", 0, offset=10, coordinator_partition=0)  # replayed: before a cut
    state.cut_partition(0)
    assert state.offset_reset_total("g", "t") == 0

    for offset in (10, 120):  # equal, then higher: progress, not a rewind
        state.apply_commit("g", "t", 0, offset=offset, coordinator_partition=0)
    assert state.offset_reset_total("g", "t") == 0

    state.apply_commit("g", "t", 0, offset=40, coordinator_partition=0)  # rewound
    state.apply_commit("g", "t", 0, offset=40, coordinator_partition=0)  # re-committed: same event
    state.apply_commit("g", "t", 0, offset=500, coordinator_partition=0)  # caught up at once
    assert state.offset_reset_total("g", "t") == 1


def test_a_readmitted_key_starts_without_a_previous_cut() -> None:
    state = StreamState(max_group_partitions=10)
    state.apply_commit("g", "t", 0, offset=100, coordinator_partition=0)
    state.cut_partition(0)
    state.delete("g", "t", 0)

    state.apply_commit("g", "t", 0, offset=5, coordinator_partition=0)  # re-admitted: no cut yet
    state.apply_commit("g", "t", 0, offset=1, coordinator_partition=0)

    assert state.offset_reset_total("g", "t") == 0


def test_a_reset_event_counts_only_for_a_key_with_a_cut() -> None:
    """A key re-admitted since the cycle's scan has no cut and is not the key the event was on."""
    state = StreamState(max_group_partitions=10)
    state.apply_commit("g", "t", 0, offset=1, coordinator_partition=0)

    state.record_reset_event("g", "t", 0)
    assert state.offset_reset_total("g", "t") == 0

    state.cut_partition(0)
    state.record_reset_event("g", "t", 0)
    assert state.offset_reset_total("g", "t") == 1


def test_offset_reset_total_counts_per_group_topic() -> None:
    state = StreamState(max_group_partitions=10)
    state.apply_commit("g", "t", 0, offset=1, coordinator_partition=0)

    state.record_offset_reset("g", "t")
    state.record_offset_reset("g", "t")

    assert state.offset_reset_total("g", "t") == 2
    assert state.offset_reset_total("g", "other") == 0


def test_offset_reset_total_series_removed_when_group_topic_empties() -> None:
    """The reset counter series is dropped along with the last key of the pair."""
    state = StreamState(max_group_partitions=10)
    state.apply_commit("g", "t", 0, offset=1, coordinator_partition=0)
    state.record_offset_reset("g", "t")

    state.delete("g", "t", 0)

    assert state.offset_reset_total("g", "t") == 0


def test_update_truncated_flags_persists_and_skips_deleted_keys() -> None:
    state = StreamState(max_group_partitions=10)
    state.apply_commit("g", "t", 0, offset=1, coordinator_partition=0)
    state.apply_commit("g", "t", 1, offset=1, coordinator_partition=0)
    state.delete("g", "t", 1)

    state.update_truncated_flags({("g", "t", 0): True, ("g", "t", 1): True})

    assert state.get("g", "t", 0).previously_truncated is True  # type: ignore[union-attr]
    assert state.get("g", "t", 1) is None


def test_drain_emptied_group_topics_collects_from_delete_and_clear_and_gc() -> None:
    """Every source of emptying (tombstone, out-of-range reset, GC) feeds one queue."""
    state = StreamState(max_group_partitions=10, state_gc_cycles=1)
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
