"""Property tests for the invariants testable without a live Kafka cluster."""

from __future__ import annotations

import dataclasses
import json
import logging

from confluent_kafka import KafkaError, TopicPartition
from conftest import OffsetInfo
from hypothesis import given
from hypothesis import settings as hyp_settings
from hypothesis import strategies as st

from kafka_lag_age_exporter import barrier as barrier_mod
from kafka_lag_age_exporter import offsets_stream
from kafka_lag_age_exporter.config import Settings
from kafka_lag_age_exporter.cycle import BusinessSnapshot, CycleOutcome, CycleResult, Publisher
from kafka_lag_age_exporter.engine import (
    KeyState,
    LagAgeInputs,
    LagAgeResult,
    aggregate_lag_age,
    evaluate_lag_age,
)
from kafka_lag_age_exporter.log import JsonFormatter, is_secret_field, redact_fields
from kafka_lag_age_exporter.state import StreamState

_MAX_PAIR_SKEW_SECONDS = 30.0
_MAX_HISTORY_SECONDS = 43_200.0


@st.composite
def _inputs(draw: st.DrawFn, *, caught_up: bool = False) -> LagAgeInputs:
    committed = draw(st.integers(min_value=0, max_value=10**9))
    if caught_up:
        high_watermark: int | None = committed
    else:
        high_watermark = draw(st.one_of(st.none(), st.integers(min_value=0, max_value=10**9)))
    watermarks = sorted(set(draw(st.lists(st.integers(min_value=0, max_value=10**9), max_size=8))))
    if high_watermark is not None and (not watermarks or watermarks[-1] < high_watermark):
        watermarks.append(high_watermark)
    gaps = draw(
        st.lists(
            st.floats(min_value=0.1, max_value=10_000.0),
            min_size=len(watermarks),
            max_size=len(watermarks),
        )
    )
    seen, t = [], 0.0
    for gap in gaps:
        t += gap
        seen.append(t)
    return LagAgeInputs(
        committed_offset=committed,
        high_watermark=high_watermark,
        pair_skew_seconds=draw(st.floats(min_value=0.0, max_value=120.0, allow_nan=False)),
        history_watermarks=watermarks,
        history_seen=seen,
        history_started_at=draw(st.floats(min_value=0.0, max_value=seen[0] if seen else 0.0)),
        previously_truncated=draw(st.booleans()),
        max_pair_skew_seconds=_MAX_PAIR_SKEW_SECONDS,
        max_history_seconds=_MAX_HISTORY_SECONDS,
    )


@given(inputs=_inputs())
def test_published_lag_and_lag_age_are_never_negative_nor_above_the_maximum(
    inputs: LagAgeInputs,
) -> None:
    result = evaluate_lag_age(inputs).result
    if result.raw_backlog is not None:
        assert result.raw_backlog >= 0
    if result.lag_age_seconds is not None:
        assert 0.0 <= result.lag_age_seconds <= _MAX_HISTORY_SECONDS


@given(inputs=_inputs(caught_up=True))
def test_zero_backlog_always_has_zero_lag_age(inputs: LagAgeInputs) -> None:
    result = evaluate_lag_age(inputs).result
    if result.state in (KeyState.STALE, KeyState.UNAVAILABLE):
        return  # skewed: nothing published
    assert result.raw_backlog == 0
    assert result.lag_age_seconds == 0.0
    assert result.capped is False


@given(inputs=_inputs())
def test_missing_stale_or_unavailable_data_is_never_a_zero(inputs: LagAgeInputs) -> None:
    result = evaluate_lag_age(inputs).result
    if result.state in (KeyState.STALE, KeyState.UNAVAILABLE):
        assert result.raw_backlog is None
        assert result.lag_age_seconds is None
    if result.raw_backlog is None:
        assert result.lag_age_seconds is None  # never withheld-backlog-but-published-age
    if result.lag_age_seconds == 0.0:
        assert result.raw_backlog == 0  # zero lag age only when caught up


_results = st.builds(
    LagAgeResult,
    state=st.sampled_from(list(KeyState)),
    raw_backlog=st.one_of(st.none(), st.integers(min_value=0, max_value=10**6)),
    lag_age_seconds=st.one_of(
        st.none(), st.floats(min_value=0.0, max_value=_MAX_HISTORY_SECONDS, allow_nan=False)
    ),
    capped=st.booleans(),
)


@given(partitions=st.lists(_results, min_size=1, max_size=6))
def test_aggregate_never_turns_a_missing_partition_into_zero(
    partitions: list[LagAgeResult],
) -> None:
    aggregate = aggregate_lag_age(partitions)
    lags = [p.raw_backlog for p in partitions]
    if any(lag is None for lag in lags):
        assert aggregate.offset_lag is None
    else:
        assert aggregate.offset_lag == sum(lag for lag in lags if lag is not None)
    ages = [p.lag_age_seconds for p in partitions]
    if any(age is None for age in ages):
        assert aggregate.lag_age_seconds is None
    else:
        assert aggregate.lag_age_seconds == max(age for age in ages if age is not None)
        assert aggregate.lag_age_capped == any(p.capped for p in partitions)


@given(count=st.integers(min_value=1, max_value=6), state=st.sampled_from(list(KeyState)))
def test_aggregate_of_all_caught_up_partitions_is_zero(count: int, state: KeyState) -> None:
    partitions = [LagAgeResult(state, 0, 0.0, False) for _ in range(count)]
    aggregate = aggregate_lag_age(partitions)
    assert aggregate.offset_lag == 0
    assert aggregate.lag_age_seconds == 0.0
    assert aggregate.lag_age_capped is False


def _business(size: int) -> BusinessSnapshot:
    keys = {("g", "t", i): LagAgeResult(KeyState.OK, i, float(i), False) for i in range(size)}
    return BusinessSnapshot(keys=keys, topics={})


_cycle_results = st.builds(
    CycleResult,
    outcome=st.sampled_from(list(CycleOutcome)),
    business=st.integers(min_value=0, max_value=3).map(_business),
    completed_at=st.floats(min_value=0.0, max_value=1_000.0, allow_nan=False),
    bootstrap_complete=st.booleans(),
    emptied_group_topics=st.just(()),
)


def _in_time_order(results: list[CycleResult]) -> list[CycleResult]:
    """Cycles complete on the monotonic clock, so completion times never go backwards."""
    times = sorted(result.completed_at for result in results)
    return [dataclasses.replace(r, completed_at=t) for r, t in zip(results, times, strict=True)]


@given(
    fail_closed=st.booleans(),
    results=st.lists(_cycle_results, min_size=1, max_size=8).map(_in_time_order),
)
@hyp_settings(deadline=None)
def test_published_business_always_comes_from_exactly_one_cycle(
    fail_closed: bool, results: list[CycleResult]
) -> None:
    publisher = Publisher(
        fail_closed=fail_closed, snapshot_grace_seconds=5.0, collection_interval_seconds=15.0
    )
    seen: list[BusinessSnapshot] = []
    for result in results:
        publisher.publish(result)
        seen.append(result.business)
        business = publisher.business
        if business is None or any(business is snapshot for snapshot in seen):
            continue
        # Fail-closed: otherwise it is this cycle's states with no business value at all.
        assert {k: r.state for k, r in business.keys.items()} == {
            k: r.state for k, r in result.business.keys.items()
        }
        assert not business.topics
        assert all(
            r.raw_backlog is None and r.lag_age_seconds is None for r in business.keys.values()
        )


@given(results=st.lists(_cycle_results, min_size=1, max_size=8))
@hyp_settings(deadline=None)
def test_complete_failure_in_fail_closed_mode_publishes_no_available_business(
    results: list[CycleResult],
) -> None:
    publisher = Publisher(
        fail_closed=True, snapshot_grace_seconds=0.0, collection_interval_seconds=15.0
    )
    for result in results:
        publisher.publish(result)
        if not result.bootstrap_complete:
            assert publisher.business is None
        if not result.bootstrap_complete or result.outcome is CycleOutcome.FAILURE:
            assert publisher.business_metrics_available is False


class _FakeClock:
    def __init__(self, start: float = 0.0) -> None:
        self.value = start

    def __call__(self) -> float:
        return self.value

    def advance(self, seconds: float) -> None:
        self.value += seconds


class _ClockedFuture:
    """Answers at an absolute fake-clock time; waiting on it advances the clock, and a wait
    shorter than the remaining delay times out, like `concurrent.futures.Future`."""

    def __init__(self, clock: _FakeClock, answer_at: float) -> None:
        self._clock = clock
        self._answer_at = answer_at

    def result(self, timeout: float | None = None) -> OffsetInfo:
        wait = max(0.0, self._answer_at - self._clock.value)
        if timeout is not None and wait > timeout:
            self._clock.advance(timeout)
            raise TimeoutError
        self._clock.advance(wait)
        return OffsetInfo(0)  # already caught up: no phase-2 wait, isolating phase-1 timing


class _FakeDeadlineAdmin:
    """Batched `list_offsets()` whose per-partition answers arrive after `delays`."""

    def __init__(self, delays: dict[int, float]) -> None:
        self._delays = delays
        self.clock = _FakeClock()
        self.request_timeouts: list[float] = []

    def list_offsets(
        self, requests: dict[TopicPartition, object], **kwargs: float
    ) -> dict[TopicPartition, _ClockedFuture]:
        self.request_timeouts.append(kwargs["request_timeout"])
        sent_at = self.clock.value
        return {
            tp: _ClockedFuture(self.clock, sent_at + self._delays.get(tp.partition, 0.0))
            for tp in requests
        }


@given(
    timeout_seconds=st.floats(min_value=0.01, max_value=5.0, allow_nan=False),
    delays=st.lists(
        st.floats(min_value=0.0, max_value=10.0, allow_nan=False), min_size=1, max_size=8
    ),
)
@hyp_settings(max_examples=50, deadline=None)
def test_barrier_query_phase_never_exceeds_its_configured_deadline(
    timeout_seconds: float, delays: list[float]
) -> None:
    admin = _FakeDeadlineAdmin(dict(enumerate(delays)))
    state = StreamState()
    applied_position = {i: 0 for i in range(len(delays))}
    barrier_state = barrier_mod.BarrierState()
    start = admin.clock.value

    result = barrier_mod.run_barrier(
        admin,  # type: ignore[arg-type]
        state,
        applied_position,
        barrier_state,
        timeout_seconds=timeout_seconds,
        monotonic=admin.clock,
    )

    assert admin.clock.value - start <= timeout_seconds + 1e-9
    assert all(t <= timeout_seconds + 1e-9 for t in admin.request_timeouts)
    # A partition passes exactly when its answer arrived within the budget.
    assert result.passed_partitions == {p for p, d in enumerate(delays) if d <= timeout_seconds}


def _settings(**overrides: object) -> Settings:
    values: dict[str, object] = {
        "cluster_name": "test-cluster",
        "monitoring_group_id": "__exporter",
        "collection_interval_seconds": 15,
        "offsets_catchup_timeout_seconds": 3,
        "watermark_request_timeout_ms": 3000,
        "watermark_collection_deadline_seconds": 7.5,
        "watermark_batch_size": 5000,
        "max_watermark_batches_in_flight": 4,
        "max_pair_skew_seconds": 30,
        "allow_pair_skew_below_recommended": False,
        "fail_closed": True,
        "snapshot_grace_seconds": 0,
        "lag_age_fine_history_seconds": 3600,
        "lag_age_coarse_step_seconds": 900,
        "lag_age_max_history_seconds": 43200,
        "max_group_partitions": 100_000,
        "state_gc_cycles": 20,
        "group_allowlist": (),
        "group_denylist": (),
        "topic_allowlist": (),
        "topic_denylist": (),
        "diagnostic_metrics_enabled": False,
        "metrics_host": "127.0.0.1",
        "metrics_port": 9443,
        "metrics_tls_cert_file": "cert.pem",
        "metrics_tls_key_file": "key.pem",
        "metrics_client_ca_file": "ca.pem",
        "metrics_tls_reload_interval_seconds": 60,
        "probe_host": "127.0.0.1",
        "probe_port": 8080,
        "log_level": "INFO",
    }
    values.update(overrides)
    return Settings(**values)  # type: ignore[arg-type]


def _encode_string(value: str) -> bytes:
    body = value.encode("utf-8")
    return len(body).to_bytes(2, "big", signed=True) + body


def _encode_commit_key(group: str, topic: str, partition: int) -> bytes:
    return (
        (1).to_bytes(2, "big", signed=True)
        + _encode_string(group)
        + _encode_string(topic)
        + partition.to_bytes(4, "big", signed=True)
    )


def _encode_commit_value(offset: int) -> bytes:
    return (
        (0).to_bytes(2, "big", signed=True)
        + offset.to_bytes(8, "big", signed=True)
        + _encode_string("")
        + (0).to_bytes(8, "big", signed=True)
    )


class _FakeError:
    def __init__(self, code: int) -> None:
        self._code = code

    def code(self) -> int:
        return self._code


class _FakeMessage:
    def __init__(
        self,
        partition: int | None,
        offset: int,
        key: bytes | None = None,
        value: bytes | None = None,
        error: _FakeError | None = None,
        topic: str | None = "__consumer_offsets",
    ) -> None:
        self._partition = partition
        self._offset = offset
        self._key = key
        self._value = value
        self._error = error
        self._topic = topic

    def partition(self) -> int | None:
        return self._partition

    def offset(self) -> int:
        return self._offset

    def key(self) -> bytes | None:
        return self._key

    def value(self) -> bytes | None:
        return self._value

    def error(self) -> _FakeError | None:
        return self._error

    def topic(self) -> str | None:
        return self._topic


class _FakeStreamConsumer:
    """Records whether the offsets-stream poll loop ever tries to commit."""

    def __init__(self) -> None:
        self.commit_calls = 0

    def get_watermark_offsets(
        self, tp: TopicPartition, timeout: float = -1, cached: bool = False
    ) -> tuple[int, int]:
        return (0, 0)

    def commit(self, *args: object, **kwargs: object) -> None:
        self.commit_calls += 1

    def position(self, partitions: list[TopicPartition]) -> list[TopicPartition]:
        return partitions


_commit_messages = st.builds(
    _FakeMessage,
    partition=st.integers(min_value=0, max_value=3),
    offset=st.integers(min_value=0, max_value=10**6),
    key=st.builds(
        _encode_commit_key,
        group=st.text(alphabet="abc", min_size=1, max_size=3),
        topic=st.text(alphabet="xyz", min_size=1, max_size=3),
        partition=st.integers(min_value=0, max_value=3),
    ),
    value=st.one_of(st.none(), st.integers(min_value=0, max_value=10**6).map(_encode_commit_value)),
)
_eof_messages = st.builds(
    _FakeMessage,
    partition=st.integers(min_value=0, max_value=3),
    offset=st.integers(min_value=0, max_value=10**6),
    error=st.just(_FakeError(KafkaError._PARTITION_EOF)),
)
_reset_messages = st.builds(
    _FakeMessage,
    partition=st.integers(min_value=0, max_value=3),
    offset=st.just(0),
    error=st.just(_FakeError(KafkaError._AUTO_OFFSET_RESET)),
)
_stream_messages = st.lists(
    st.one_of(_commit_messages, _eof_messages, _reset_messages), min_size=0, max_size=15
)


@given(messages=_stream_messages)
@hyp_settings(deadline=None)
def test_offsets_stream_never_commits_regardless_of_what_it_polls(
    messages: list[_FakeMessage],
) -> None:
    consumer = _FakeStreamConsumer()
    ctx = offsets_stream.PollContext(
        consumer=consumer,  # type: ignore[arg-type]
        state=StreamState(),
        applied_position={i: 0 for i in range(4)},
        settings=_settings(),
    )

    offsets_stream.apply_batch(messages, ctx)  # type: ignore[arg-type]

    assert consumer.commit_calls == 0


class _FakeTopicMetadata:
    def __init__(self, partition_ids: list[int]) -> None:
        self.partitions = {p: object() for p in partition_ids}
        self.error = None  # librdkafka's TopicMetadata.error is None on success


class _FakeClusterMetadata:
    def __init__(self, topic: str, partition_ids: list[int]) -> None:
        self.topics = {topic: _FakeTopicMetadata(partition_ids)}


class _FakeAssignConsumer:
    def __init__(self, partition_ids: list[int]) -> None:
        self._partition_ids = partition_ids
        self.assigned: list[TopicPartition] = []

    def list_topics(self, topic: str | None = None, timeout: float = -1) -> _FakeClusterMetadata:
        return _FakeClusterMetadata(topic or "", self._partition_ids)

    def assign(self, partitions: list[TopicPartition]) -> None:
        self.assigned = partitions

    def get_watermark_offsets(
        self, tp: TopicPartition, timeout: float = -1, cached: bool = False
    ) -> tuple[int, int]:
        return (0, 0)


@given(
    partition_ids=st.lists(
        st.integers(min_value=0, max_value=50), min_size=1, max_size=10, unique=True
    )
)
def test_assignment_only_ever_touches_the_consumer_offsets_topic(
    partition_ids: list[int],
) -> None:
    consumer = _FakeAssignConsumer(partition_ids)

    offsets_stream.assign_all_partitions(consumer, timeout=5.0)  # type: ignore[arg-type]

    assert consumer.assigned
    assert all(tp.topic == offsets_stream.OFFSETS_TOPIC for tp in consumer.assigned)


_identifier_fragments = st.text(
    alphabet=st.characters(whitelist_categories=("Ll", "Nd"), whitelist_characters="._-"),
    max_size=10,
)


@given(
    substring=st.sampled_from(["password", "secret", "token", "sasl.jaas.config"]),
    prefix=_identifier_fragments,
    suffix=_identifier_fragments,
    value=st.text(),
)
def test_secret_bearing_field_names_are_always_redacted(
    substring: str, prefix: str, suffix: str, value: str
) -> None:
    name = f"{prefix}{substring}{suffix}"
    assert is_secret_field(name)
    assert redact_fields({name: value})[name] == "REDACTED"


_secret_substrings = ("password", "secret", "token", "sasl.jaas.config")
_prefixes_without_other_secrets = _identifier_fragments.filter(
    lambda fragment: not any(substring in fragment for substring in _secret_substrings)
)


@given(prefix=_prefixes_without_other_secrets, value=st.text())
def test_key_named_fields_are_redacted_unless_a_file_location(prefix: str, value: str) -> None:
    name = f"{prefix}key"
    assert is_secret_field(name)
    assert redact_fields({name: value})[name] == "REDACTED"
    assert not is_secret_field(f"{name}.location")


@given(value=st.text(min_size=1))
def test_json_formatter_never_emits_a_secret_value(value: str) -> None:
    logger = logging.getLogger("test_invariants_secret")
    record = logger.makeRecord(
        "test", logging.INFO, "test.py", 1, "message", (), None, extra={"sasl.password": value}
    )
    payload = json.loads(JsonFormatter().format(record))
    assert payload["sasl.password"] == "REDACTED"


@given(
    max_group_partitions=st.integers(min_value=1, max_value=20),
    partitions=st.lists(
        st.tuples(
            st.text(alphabet="ab", min_size=1, max_size=2),
            st.text(alphabet="xy", min_size=1, max_size=2),
            st.integers(min_value=0, max_value=5),
        ),
        max_size=200,
    ),
)
@hyp_settings(max_examples=50)
def test_key_count_never_exceeds_configured_capacity(
    max_group_partitions: int, partitions: list[tuple[str, str, int]]
) -> None:
    state = StreamState(max_group_partitions=max_group_partitions)
    for offset, (group, topic, partition) in enumerate(partitions):
        state.apply_commit(group, topic, partition, offset=offset, coordinator_partition=0)
        assert len(state) <= max_group_partitions


@given(commit_count=st.integers(min_value=0, max_value=500))
@hyp_settings(max_examples=50)
def test_per_key_state_is_one_cut_regardless_of_commit_rate(commit_count: int) -> None:
    state = StreamState(max_group_partitions=10)
    state.apply_commit("g", "t", 0, offset=0, coordinator_partition=0)

    for offset in range(commit_count):
        state.apply_commit("g", "t", 0, offset=offset, coordinator_partition=0)
        state.cut_partition(0)
        key_state = state.get("g", "t", 0)
        assert key_state is not None
        assert key_state.cut_offset == offset
