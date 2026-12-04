"""Catch-up barrier and committed-offset cut."""

from __future__ import annotations

import time
from collections.abc import Callable
from concurrent.futures import CancelledError, Future
from dataclasses import dataclass, field
from typing import Any

from confluent_kafka import IsolationLevel, KafkaException, TopicPartition
from confluent_kafka.admin import AdminClient, OffsetSpec  # type: ignore[attr-defined]

from kafka_lag_age_exporter.offsets_stream import OFFSETS_TOPIC
from kafka_lag_age_exporter.state import StreamState

_REQUEST_TIMEOUT_SHARE = 0.5  # of the remaining phase budget


@dataclass
class BarrierState:
    """Barrier bookkeeping carried across collection cycles."""

    offsets_valid_as_of: dict[int, float] = field(default_factory=dict)
    collection_errors_total: int = 0
    bootstrapped_partitions: set[int] = field(default_factory=set)
    low_watermarks: dict[int, int] = field(default_factory=dict)  # each partition's initial low
    latest_targets: dict[int, int] = field(default_factory=dict)  # latest barrier target queried
    end_offsets: dict[int, int] = field(default_factory=dict)  # this cycle's answered end offsets
    # (end offset, query time) of the last earlier cycle that answered each partition
    previous_ends: dict[int, tuple[int, float]] = field(default_factory=dict)
    last_max_catchup_lag: float = 0.0
    last_max_view_behind: float = 0.0
    last_partitions_fresh: int = 0
    last_progress_ratio: float = 0.0  # computed per cycle so scrapes never take the state lock

    bootstrap_started_at: float = field(default_factory=time.monotonic)
    bootstrap_duration_frozen: float | None = None  # frozen once bootstrap completes


@dataclass(frozen=True)
class BarrierResult:
    """One cycle's barrier outcome, per partition and overall."""

    passed_partitions: frozenset[int]
    timed_out_partitions: frozenset[int]
    max_catchup_lag: float
    bootstrap_complete: bool


def bootstrap_progress_ratio(
    barrier_state: BarrierState, applied_position: dict[int, int]
) -> float:
    """Bootstrap replay progress, clamped to [0, 1], from the latest barrier targets. Call
    under the state lock (it reads `applied_position`)."""
    if barrier_state.bootstrapped_partitions.issuperset(applied_position):
        return 1.0
    lows = barrier_state.low_watermarks
    # `low` here is each partition's low watermark as first recorded (bootstrap progress is
    # measured from where the replay began); a position below it (an out-of-range reset's
    # placeholder) counts as no progress yet. Catch-up lag uses the current cycle's low instead.
    numerator = sum(max(applied_position.get(p, low), low) - low for p, low in lows.items())
    denominator = sum(
        barrier_state.latest_targets[p] - low
        for p, low in lows.items()
        if p in barrier_state.latest_targets
    )
    if denominator <= 0:  # no target known yet, or only empty partitions answered so far
        return 0.0
    return max(0.0, min(1.0, numerator / denominator))


def _stamp(barrier_state: BarrierState, partition: int, position: int, t_query: float) -> None:
    """Stamp the view with the latest query time whose end offset is applied; an open
    transaction can hold the end above the position, and then the stamp ages."""
    if position >= barrier_state.end_offsets[partition]:
        barrier_state.offsets_valid_as_of[partition] = t_query
        return
    previous = barrier_state.previous_ends.get(partition)
    if previous is not None and position >= previous[0]:
        barrier_state.offsets_valid_as_of[partition] = previous[1]


def _view_behind(
    barrier_state: BarrierState, partition: int, position: int, t_query: float
) -> float:
    """How long the view has trailed the end offset; a never-stamped one counts from bootstrap
    start, since no earlier view of that partition was ever valid."""
    if position >= barrier_state.end_offsets[partition]:
        return 0.0
    stamps = barrier_state.offsets_valid_as_of
    valid_as_of = stamps.get(partition, barrier_state.bootstrap_started_at)
    return max(0.0, t_query - valid_as_of)


def _list_offsets(
    admin: AdminClient,
    partitions: list[int],
    spec: Any,
    isolation_level: IsolationLevel,
    timeout: float,
) -> dict[int, Future[Any]]:
    """One batched request's futures by partition; none if the request itself fails."""
    try:
        futures = admin.list_offsets(
            {TopicPartition(OFFSETS_TOPIC, p): spec for p in partitions},
            isolation_level=isolation_level,
            request_timeout=timeout,
        )
    except KafkaException:
        return {}
    return {tp.partition: future for tp, future in futures.items()}


def _offset(future: Future[Any] | None, timeout: float) -> int | None:
    """The answered offset, or None on error, timeout, or an invalid (negative) offset."""
    if future is None:
        return None
    try:
        offset = int(future.result(timeout=max(0.0, timeout)).offset)
    except KafkaException, TimeoutError, CancelledError:
        return None
    return offset if offset >= 0 else None


def _query_watermarks(
    admin: AdminClient,
    applied_position: dict[int, int],
    barrier_state: BarrierState,
    phase_deadline: float,
    monotonic: Callable[[], float],
) -> tuple[dict[int, tuple[int, int, float]], set[int]]:
    """Phase 1: every partition's low watermark, end offset and LSO in three batched calls."""
    partitions = sorted(applied_position)
    queried: dict[int, tuple[int, int, float]] = {}
    remaining = phase_deadline - monotonic()
    barrier_state.end_offsets.clear()
    if remaining > 0 and partitions:
        # Futures still unanswered at the deadline are abandoned; `request_timeout` expires
        # them well before it, so they do not overlap the watermark phase.
        earliest = OffsetSpec.earliest()  # type: ignore[no-untyped-call]
        latest = OffsetSpec.latest()  # type: ignore[no-untyped-call]
        # A batched list_offsets() resolves every partition together once all brokers answer or
        # the request times out; with one broker stalled, a timeout of the whole budget left no
        # time for the healthy partitions' cuts. Half the budget keeps the rest for them.
        request_timeout = remaining * _REQUEST_TIMEOUT_SHARE
        committed, uncommitted = IsolationLevel.READ_COMMITTED, IsolationLevel.READ_UNCOMMITTED
        t_query = monotonic()
        lows = _list_offsets(admin, partitions, earliest, committed, request_timeout)
        # A broker answers one connection's calls in order, so asking for the end offset
        # before the LSO keeps end <= LSO on a partition with no open transaction.
        ends = _list_offsets(admin, partitions, latest, uncommitted, request_timeout)
        targets = _list_offsets(admin, partitions, latest, committed, request_timeout)
        for partition in partitions:
            low = _offset(lows.get(partition), phase_deadline - monotonic())
            end = _offset(ends.get(partition), phase_deadline - monotonic())
            target = _offset(targets.get(partition), phase_deadline - monotonic())
            if low is None or end is None or target is None:
                continue
            queried[partition] = (low, target, t_query)
            barrier_state.end_offsets[partition] = end
            barrier_state.low_watermarks.setdefault(partition, low)
            barrier_state.latest_targets[partition] = target
    timed_out = set(partitions) - set(queried)
    barrier_state.collection_errors_total += len(timed_out)
    return queried, timed_out


def run_barrier(
    admin: AdminClient,
    state: StreamState,
    applied_position: dict[int, int],
    barrier_state: BarrierState,
    timeout_seconds: float,
    monotonic: Callable[[], float] = time.monotonic,
) -> BarrierResult:
    """Run one cycle's catch-up barrier and take the cuts it earns."""
    phase_deadline = monotonic() + timeout_seconds
    queried, timed_out = _query_watermarks(
        admin, applied_position, barrier_state, phase_deadline, monotonic
    )
    pending = {p: target for p, (low, target, _) in queried.items() if target > low}
    if pending:
        remaining = phase_deadline - monotonic()
        if remaining > 0:
            with state.condition:
                state.condition.wait_for(
                    lambda: all(applied_position[p] >= t for p, t in pending.items()),
                    timeout=remaining,
                )

    passed: set[int] = set()
    max_catchup_lag = max_view_behind = 0.0
    with state.condition:
        for partition, (low, target, t_query) in queried.items():
            current = applied_position[partition]
            position = max(current, low)
            # Measured from `low` at the least: nothing below it exists to catch up on (0 for an
            # empty partition, and the real distance while a reset's placeholder is pending).
            max_catchup_lag = max(max_catchup_lag, target - position)  # starts at 0.0
            if current < target and target > low:  # an empty partition always passes
                timed_out.add(partition)
                barrier_state.collection_errors_total += 1
            else:
                state.cut_partition(partition)
                _stamp(barrier_state, partition, position, t_query)
                barrier_state.bootstrapped_partitions.add(partition)
                passed.add(partition)
            behind = _view_behind(barrier_state, partition, position, t_query)
            max_view_behind = max(max_view_behind, behind)
        barrier_state.last_progress_ratio = bootstrap_progress_ratio(
            barrier_state, applied_position
        )
    for partition, (_, _, t_query) in queried.items():
        barrier_state.previous_ends[partition] = (barrier_state.end_offsets[partition], t_query)

    bootstrap_complete = barrier_state.bootstrapped_partitions.issuperset(applied_position)
    barrier_state.last_max_catchup_lag = max_catchup_lag
    barrier_state.last_max_view_behind = max_view_behind
    barrier_state.last_partitions_fresh = len(passed)
    if bootstrap_complete and barrier_state.bootstrap_duration_frozen is None:
        barrier_state.bootstrap_duration_frozen = monotonic() - barrier_state.bootstrap_started_at
    return BarrierResult(
        passed_partitions=frozenset(passed),
        timed_out_partitions=frozenset(timed_out),
        max_catchup_lag=max_catchup_lag,
        bootstrap_complete=bootstrap_complete,
    )
