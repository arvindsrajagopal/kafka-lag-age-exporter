"""Group-partition state, per-topic-partition watermark history, GC, capacity."""

from __future__ import annotations

import threading
from array import array
from collections import Counter, defaultdict
from collections.abc import Mapping
from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class HistoryLimits:
    """The three lag-age history settings, in seconds."""

    fine_history_seconds: float = 3600
    coarse_step_seconds: float = 900
    max_history_seconds: float = 43200


class WatermarkHistory:
    """One topic-partition's `(high_watermark, seen_at)` entries plus `started_at`.

    `seen_at` is the last observation at that watermark, so an idle partition adds no entry: its
    newest entry's time keeps moving forward. Two parallel arrays keep memory compact.
    """

    __slots__ = ("_thinned", "seen", "started_at", "watermarks")

    def __init__(self, high_watermark: int, seen_at: float) -> None:
        self._restart(high_watermark, seen_at)

    def __len__(self) -> int:
        return len(self.seen)

    def _restart(self, high_watermark: int, seen_at: float) -> None:
        self.watermarks = array("q", [high_watermark])
        self.seen = array("d", [seen_at])
        self.started_at = seen_at
        self._thinned = 0  # entries [0, _thinned) have already been thinned

    def observe(self, high_watermark: int, seen_at: float, limits: HistoryLimits) -> int:
        """Add one valid watermark result; returns the change in entry count."""
        before = len(self.seen)
        if high_watermark < self.watermarks[-1]:  # topic recreated: start again
            self._restart(high_watermark, seen_at)
            return 1 - before
        if high_watermark == self.watermarks[-1]:
            self.seen[-1] = seen_at
        else:
            self.watermarks.append(high_watermark)
            self.seen.append(seen_at)
        self._thin(seen_at - limits.fine_history_seconds, limits.coarse_step_seconds)
        self._expire(seen_at - limits.max_history_seconds)
        return len(self.seen) - before

    def _thin(self, fine_start: float, step: float) -> None:
        """Oldest first, drop an older entry whose neighbours are at most `step` apart."""
        # Each entry is checked once, as it ages past `fine_start`; a kept entry's neighbours only
        # move further apart afterwards, so nothing left could still be dropped. Index 0 (the
        # oldest entry) is never a candidate.
        seen, i = self.seen, max(self._thinned, 2)
        while i < len(seen) and seen[i - 1] < fine_start:  # seen[i - 1] is the candidate
            if seen[i] - seen[i - 2] <= step:
                del self.watermarks[i - 1]
                del seen[i - 1]
            else:
                i += 1
        self._thinned = i

    def _expire(self, max_start: float) -> None:
        """Drop entries older than the maximum history, keeping the newest of them."""
        seen = self.seen
        while len(seen) >= 2 and seen[1] < max_start:
            del self.watermarks[0]
            del seen[0]
            self._thinned = max(0, self._thinned - 1)


@dataclass
class GroupPartitionState:
    """Per-key state."""

    latest_committed_offset: int
    coordinator_partition: int
    cut_offset: int | None = None  # committed offset at the latest barrier cut; None before one
    unknown_topic_gc_cycles: int = 0
    decode_error: bool = False
    previously_truncated: bool = False  # last cycle's committed > high_watermark


class StreamState:
    """Group-partition state store; `condition` guards it and `applied_position` together."""

    def __init__(
        self,
        *,
        max_group_partitions: int = 50_000,
        state_gc_cycles: int = 20,
        history_limits: HistoryLimits | None = None,
    ) -> None:
        self.condition = threading.Condition()
        self._keys: dict[tuple[str, str, int], GroupPartitionState] = {}
        self._partition_keys: dict[int, set[tuple[str, str, int]]] = defaultdict(set)
        self._group_topic_counts: dict[tuple[str, str], int] = {}
        self._topic_partition_counts: dict[tuple[str, int], int] = {}
        self._histories: dict[tuple[str, int], WatermarkHistory] = {}
        self._history_limits = history_limits or HistoryLimits()
        self.watermark_history_entries = 0
        self._offset_reset_totals: dict[tuple[str, str], int] = {}
        self._pending_emptied_group_topics: set[tuple[str, str]] = set()
        self.max_group_partitions = max_group_partitions
        self._state_gc_cycles = state_gc_cycles
        self.capacity_rejected_total = 0
        self.records_processed_total = 0
        self.decoder_errors_total = 0
        self.decoder_skipped_records_total: Counter[str] = Counter()
        self.group_auth_errors_total = 0

    @property
    def capacity_exceeded(self) -> bool:
        """Whether the key count is at or over `max_group_partitions`."""
        return len(self._keys) >= self.max_group_partitions

    def _index_key(self, key: tuple[str, str, int], coordinator_partition: int) -> None:
        """Add `key` to the coordinator-partition index that `cut_partition` reads."""
        self._partition_keys[coordinator_partition].add(key)

    def _unindex_key(self, key: tuple[str, str, int], coordinator_partition: int) -> None:
        """Remove `key` from the coordinator-partition index. The one place `_keys` and
        `_partition_keys` must stay in sync; every removal/reassignment routes here."""
        self._partition_keys[coordinator_partition].discard(key)

    def apply_commit(
        self, group: str, topic: str, partition: int, offset: int, coordinator_partition: int
    ) -> None:
        """Upsert a key's latest offset; last-writer-wins.

        A new key beyond `max_group_partitions` is rejected, never evicting an existing key;
        it is admitted on a later commit once capacity has freed up. Call under `condition`.
        """
        key = (group, topic, partition)
        existing = self._keys.get(key)
        if existing is not None:
            # A rewound group: counted here, on every commit, so a fast catch-up cannot hide it;
            # only after the key's first cut, so bootstrap replay never counts old history.
            if existing.cut_offset is not None and offset < existing.latest_committed_offset:
                self.record_offset_reset(group, topic)
            existing.latest_committed_offset = offset
            existing.decode_error = False  # a decodable commit recovers the key
            if existing.coordinator_partition != coordinator_partition:
                self._unindex_key(key, existing.coordinator_partition)
                existing.coordinator_partition = coordinator_partition
                self._index_key(key, coordinator_partition)
            return
        if len(self._keys) >= self.max_group_partitions:
            self.capacity_rejected_total += 1
            return
        self._keys[key] = GroupPartitionState(
            latest_committed_offset=offset, coordinator_partition=coordinator_partition
        )
        self._index_key(key, coordinator_partition)
        group_topic = (group, topic)
        self._group_topic_counts[group_topic] = self._group_topic_counts.get(group_topic, 0) + 1
        topic_partition = (topic, partition)
        self._topic_partition_counts[topic_partition] = (
            self._topic_partition_counts.get(topic_partition, 0) + 1
        )

    def record_skipped(self, reason: str) -> None:
        """A key type intentionally not decoded further. Call under `condition`."""
        self.decoder_skipped_records_total[reason] += 1

    def record_group_auth_error(self) -> None:
        """A client-level FindCoordinator failure for `MONITORING_GROUP_ID`: missing
        the group's Describe ACL. Fetches on manually assigned partitions never need a
        coordinator, so this would otherwise pass silently. Call under `condition`.
        """
        self.group_auth_errors_total += 1

    def record_decode_error(self, group: str, topic: str, partition: int) -> None:
        """A value decode error for this key: mark it `decode_error` so cycle.py publishes
        `stale` until the next decodable commit resets the flag. A key not yet known has
        no state to mark, but the error is still counted. Call under `condition`.
        """
        self.decoder_errors_total += 1
        state = self._keys.get((group, topic, partition))
        if state is not None:
            state.decode_error = True

    def record_offset_reset(self, group: str, topic: str) -> None:
        """Count one reset event (a rewind or a truncation) for `(group, topic)`. Call under
        `condition`.
        """
        key = (group, topic)
        self._offset_reset_totals[key] = self._offset_reset_totals.get(key, 0) + 1

    def record_reset_event(self, group: str, topic: str, partition: int) -> None:
        """Count one fresh truncation event for the key's `(group, topic)`.

        A key deleted since the cycle's scan is skipped, so an emptied pair's counter is never
        recreated; so is one deleted and committed again since, which has no cut yet
        and so is not the key the event was seen on. Call under `condition`.
        """
        state = self._keys.get((group, topic, partition))
        if state is not None and state.cut_offset is not None:
            self.record_offset_reset(group, topic)

    def offset_reset_total(self, group: str, topic: str) -> int:
        """Reset events counted so far for `(group, topic)`."""
        return self._offset_reset_totals.get((group, topic), 0)

    def cut_partition(self, coordinator_partition: int) -> None:
        """Take the cut for every key on coordinator partition `p`: its current committed offset.

        Indexed by coordinator partition so one cycle's cuts cost O(keys) overall, not
        O(keys x offsets-partitions). Call under `condition`.
        """
        for key in self._partition_keys.get(coordinator_partition, ()):
            key_state = self._keys.get(key)
            if key_state is not None:
                key_state.cut_offset = key_state.latest_committed_offset

    def delete(self, group: str, topic: str, partition: int) -> tuple[str, str] | None:
        """Remove a key, e.g. on a tombstone.

        Returns `(group, topic)` for a direct caller if this emptied the pair, else `None`;
        `run_cycle` reads `drain_emptied_group_topics` instead (this runs on the poll thread).
        Call under `condition`.
        """
        key = (group, topic, partition)
        removed = self._keys.pop(key, None)
        if removed is None:
            return None
        self._unindex_key(key, removed.coordinator_partition)
        if self._untrack_key(group, topic, partition):
            return (group, topic)
        return None

    def note_cycle_outcome(
        self,
        *,
        complete_failure: bool,
        unknown_topic_partitions: set[tuple[str, int]],
        answered_topic_partitions: set[tuple[str, int]],
    ) -> list[tuple[str, str]]:
        """Advance per-key GC bookkeeping for one cycle: unknown-topic advances toward
        deletion, a valid answer resets, no answer at all leaves unchanged. Complete
        failure counts for nothing. Returns this call's own emptied pairs for a direct caller;
        `run_cycle` reads `drain_emptied_group_topics` instead. Call under `condition`.
        """
        if complete_failure:
            return []
        emptied: list[tuple[str, str]] = []
        for key in list(self._keys):
            group, topic, partition = key
            gp_state = self._keys[key]
            topic_partition = (topic, partition)
            if topic_partition in unknown_topic_partitions:
                gp_state.unknown_topic_gc_cycles += 1
                if gp_state.unknown_topic_gc_cycles >= self._state_gc_cycles:
                    del self._keys[key]
                    self._unindex_key(key, gp_state.coordinator_partition)
                    if self._untrack_key(group, topic, partition):
                        emptied.append((group, topic))
                continue
            if topic_partition in answered_topic_partitions:
                gp_state.unknown_topic_gc_cycles = 0
        return emptied

    def _untrack_key(self, group: str, topic: str, partition: int) -> bool:
        """Bookkeeping for one removed key; returns whether its `(group, topic)` emptied."""
        # Every key removal routes here, so a topic-partition's history goes with its last key.
        topic_partition = (topic, partition)
        remaining = self._topic_partition_counts[topic_partition] - 1
        if remaining <= 0:
            del self._topic_partition_counts[topic_partition]
            history = self._histories.pop(topic_partition, None)
            if history is not None:
                self.watermark_history_entries -= len(history)
        else:
            self._topic_partition_counts[topic_partition] = remaining
        return self._untrack_group_topic(group, topic)

    def observe_watermark(
        self, topic: str, partition: int, high_watermark: int, seen_at: float
    ) -> WatermarkHistory | None:
        """Add a valid watermark to its history and return it (`None` if unmonitored)."""
        # Call under `condition`: the history index is shared with the poll thread's deletes.
        topic_partition = (topic, partition)
        if topic_partition not in self._topic_partition_counts:
            return None
        history = self._histories.get(topic_partition)
        if history is None:
            history = self._histories[topic_partition] = WatermarkHistory(high_watermark, seen_at)
            self.watermark_history_entries += 1
            return history
        self.watermark_history_entries += history.observe(
            high_watermark, seen_at, self._history_limits
        )
        return history

    def forget_watermark_history(self, topic: str, partition: int) -> None:
        """Drop a topic-partition's history, e.g. on an unknown-topic answer. Hold `condition`."""
        history = self._histories.pop((topic, partition), None)
        if history is not None:
            self.watermark_history_entries -= len(history)

    def watermark_history(self, topic: str, partition: int) -> WatermarkHistory | None:
        """A topic-partition's history, if it has one. Call under `condition`."""
        return self._histories.get((topic, partition))

    def _untrack_group_topic(self, group: str, topic: str) -> bool:
        """Decrement the `(group, topic)` key count; return whether it just reached zero.

        The one place a pair's emptying is recorded: drops its `offset_reset_total`
        series and queues the pair for `drain_emptied_group_topics` regardless of which of
        `delete`/`note_cycle_outcome`/`clear_coordinator_partition` triggered it.
        """
        group_topic = (group, topic)
        remaining = self._group_topic_counts[group_topic] - 1
        if remaining <= 0:
            del self._group_topic_counts[group_topic]
            self._offset_reset_totals.pop(group_topic, None)
            self._pending_emptied_group_topics.add(group_topic)
            return True
        self._group_topic_counts[group_topic] = remaining
        return False

    def drain_emptied_group_topics(self) -> list[tuple[str, str]]:
        """Pop every `(group, topic)` pair emptied since the last drain, for the metrics
        collector to remove their `offset_reset_total` series. Call under `condition`.
        """
        emptied = list(self._pending_emptied_group_topics)
        self._pending_emptied_group_topics.clear()
        return emptied

    def clear_coordinator_partition(self, coordinator_partition: int) -> list[tuple[str, str]]:
        """Drop every key owned by coordinator partition `p`, e.g. an out-of-range reset.

        Returns `(group, topic)` pairs whose last key was just dropped, for a direct
        caller; see `delete`'s docstring for why `run_cycle` reads `drain_emptied_group_topics`
        instead. Call under `condition`.
        """
        stale_keys = self._partition_keys.pop(coordinator_partition, set())
        emptied: list[tuple[str, str]] = []
        for group, topic, partition in stale_keys:
            del self._keys[(group, topic, partition)]
            if self._untrack_key(group, topic, partition):
                emptied.append((group, topic))
        return emptied

    def get(self, group: str, topic: str, partition: int) -> GroupPartitionState | None:
        """Read a key's state. Call under `condition`."""
        return self._keys.get((group, topic, partition))

    def snapshot(self) -> list[tuple[tuple[str, str, int], GroupPartitionState]]:
        """Every key and its current state, for one cycle's read. Call under `condition`."""
        return list(self._keys.items())

    def update_truncated_flags(self, flags: Mapping[tuple[str, str, int], bool]) -> None:
        """Persist each key's truncated flag, the baseline for detecting a
        *newly observed* truncation: this cycle's `committed_offset > high_watermark`, or the
        carried value when a stale or unavailable cycle cannot tell. A key omitted from `flags`
        (forced stale: barrier failure, decode error, no fresh cut) keeps its previous value.
        Call under `condition`."""
        for key, truncated in flags.items():
            gp_state = self._keys.get(key)
            if gp_state is not None:
                gp_state.previously_truncated = truncated

    def __len__(self) -> int:
        return len(self._keys)
