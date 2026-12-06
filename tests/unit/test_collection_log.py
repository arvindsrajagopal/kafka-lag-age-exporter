"""Unit tests for the classified-error log lines."""

from __future__ import annotations

import json
import logging
from types import SimpleNamespace

import pytest

from kafka_lag_age_exporter import __main__ as main_module
from kafka_lag_age_exporter.barrier import BarrierState
from kafka_lag_age_exporter.cycle import BusinessSnapshot, CycleOutcome, CycleResult, CycleState
from kafka_lag_age_exporter.engine import KeyState, LagAgeResult
from kafka_lag_age_exporter.log import JsonFormatter

_EXPECTED_FIELDS = {
    "outcome",
    "new_errors",
    "stale_partitions",
    "unavailable_partitions",
    "offsets_partitions_fresh",
    "offsets_partitions_total",
    "hints",
}


def _ctx(fresh: int = 50, total: int = 50) -> SimpleNamespace:
    barrier_state = BarrierState()
    barrier_state.last_partitions_fresh = fresh
    return SimpleNamespace(
        cycle_state=CycleState(),
        barrier_state=barrier_state,
        applied_position=dict.fromkeys(range(total), 0),
    )


def _result(
    outcome: CycleOutcome, states: list[KeyState] | None = None, bootstrap_complete: bool = True
) -> CycleResult:
    keys = {("g", "t", i): LagAgeResult(s, None, None, False) for i, s in enumerate(states or [])}
    return CycleResult(
        outcome=outcome,
        business=BusinessSnapshot(keys=keys, topics={}),
        completed_at=0.0,
        bootstrap_complete=bootstrap_complete,
        emptied_group_topics=(),
    )


def _records(caplog: pytest.LogCaptureFixture) -> list[logging.LogRecord]:
    return [
        r for r in caplog.records if r.message in ("collection degraded", "collection recovered")
    ]


def test_barrier_timeouts_during_bootstrap_are_not_logged(caplog: pytest.LogCaptureFixture) -> None:
    ctx, log = _ctx(), main_module.CollectionLog()
    ctx.cycle_state.record_error("offset_stream")
    with caplog.at_level(logging.INFO):
        log.observe(_result(CycleOutcome.UNKNOWN, bootstrap_complete=False), ctx, now=0.0)  # type: ignore[arg-type]
    assert _records(caplog) == []


def test_other_errors_during_bootstrap_are_logged(caplog: pytest.LogCaptureFixture) -> None:
    """An auth or connectivity failure can be why bootstrap never finishes."""
    ctx, log = _ctx(), main_module.CollectionLog()
    ctx.cycle_state.record_error("offset_stream")
    ctx.cycle_state.record_error("auth")
    with caplog.at_level(logging.INFO):
        log.observe(_result(CycleOutcome.FAILURE, bootstrap_complete=False), ctx, now=0.0)  # type: ignore[arg-type]
    (record,) = _records(caplog)
    assert record.new_errors == {"auth": 1}


def test_errors_coming_and_going_still_repeat_at_most_once_a_minute(
    caplog: pytest.LogCaptureFixture,
) -> None:
    ctx, log = _ctx(), main_module.CollectionLog()
    with caplog.at_level(logging.INFO):
        for i, now in enumerate((0.0, 15.0, 30.0, 45.0)):
            if i % 2 == 0:
                ctx.cycle_state.record_error("watermark")
            log.observe(_result(CycleOutcome.PARTIAL), ctx, now=now)  # type: ignore[arg-type]
    assert len(_records(caplog)) == 1


def test_silent_on_clean_success(caplog: pytest.LogCaptureFixture) -> None:
    ctx, log = _ctx(), main_module.CollectionLog()
    with caplog.at_level(logging.INFO):
        log.observe(_result(CycleOutcome.SUCCESS), ctx, now=0.0)  # type: ignore[arg-type]
    assert _records(caplog) == []


def test_degraded_cycle_logs_one_actionable_warning(caplog: pytest.LogCaptureFixture) -> None:
    ctx, log = _ctx(fresh=34), main_module.CollectionLog()
    for _ in range(16):
        ctx.cycle_state.record_error("offset_stream")
    states = [KeyState.STALE] * 3 + [KeyState.UNAVAILABLE] + [KeyState.OK]
    with caplog.at_level(logging.INFO):
        log.observe(_result(CycleOutcome.PARTIAL, states), ctx, now=0.0)  # type: ignore[arg-type]
    (record,) = _records(caplog)
    assert record.levelno == logging.WARNING
    assert record.message == "collection degraded"
    assert record.outcome == "partial"
    assert record.new_errors == {"offset_stream": 16}
    assert (record.stale_partitions, record.unavailable_partitions) == (3, 1)
    assert (record.offsets_partitions_fresh, record.offsets_partitions_total) == (34, 50)
    assert "OFFSETS_CATCHUP_TIMEOUT_SECONDS" in record.hints["offset_stream"]


def test_persisting_degradation_repeats_at_most_once_a_minute(
    caplog: pytest.LogCaptureFixture,
) -> None:
    ctx, log = _ctx(fresh=34), main_module.CollectionLog()
    with caplog.at_level(logging.INFO):
        for now in (0.0, 15.0, 30.0, 45.0, 60.0, 75.0):
            ctx.cycle_state.record_error("offset_stream")
            log.observe(_result(CycleOutcome.PARTIAL), ctx, now=now)  # type: ignore[arg-type]
    assert [r.levelno for r in _records(caplog)] == [logging.WARNING, logging.WARNING]  # 0 s, 60 s


def test_a_changed_error_mix_logs_immediately(caplog: pytest.LogCaptureFixture) -> None:
    ctx, log = _ctx(), main_module.CollectionLog()
    with caplog.at_level(logging.INFO):
        ctx.cycle_state.record_error("offset_stream")
        log.observe(_result(CycleOutcome.PARTIAL), ctx, now=0.0)  # type: ignore[arg-type]
        ctx.cycle_state.record_error("watermark")
        log.observe(_result(CycleOutcome.PARTIAL), ctx, now=15.0)  # type: ignore[arg-type]
    assert [r.new_errors for r in _records(caplog)] == [{"offset_stream": 1}, {"watermark": 1}]


def test_recovery_logs_once_with_the_degraded_duration(caplog: pytest.LogCaptureFixture) -> None:
    ctx, log = _ctx(), main_module.CollectionLog()
    with caplog.at_level(logging.INFO):
        ctx.cycle_state.record_error("offset_stream")
        log.observe(_result(CycleOutcome.PARTIAL), ctx, now=0.0)  # type: ignore[arg-type]
        log.observe(_result(CycleOutcome.SUCCESS), ctx, now=45.0)  # type: ignore[arg-type]
        log.observe(_result(CycleOutcome.SUCCESS), ctx, now=60.0)  # type: ignore[arg-type]
    _, recovered = _records(caplog)
    assert recovered.levelno == logging.INFO
    assert recovered.message == "collection recovered"
    assert recovered.degraded_seconds == 45.0


def test_errors_in_an_otherwise_successful_cycle_are_logged(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Skew-stale keys (`calculation`) or a metrics-endpoint failure do not make a cycle partial,
    but they are still logged."""
    ctx, log = _ctx(), main_module.CollectionLog()
    ctx.cycle_state.record_error("metrics_endpoint")
    with caplog.at_level(logging.INFO):
        log.observe(_result(CycleOutcome.SUCCESS), ctx, now=0.0)  # type: ignore[arg-type]
    (record,) = _records(caplog)
    assert record.new_errors == {"metrics_endpoint": 1}


def test_metrics_endpoint_hint_names_only_the_counted_reload_failure() -> None:
    """Only a failed certificate reload is counted; TLS handshake failures are not."""
    assert main_module._ERROR_HINTS["metrics_endpoint"] == (
        "metrics TLS certificate reload failed; the previously loaded certificate stays in use"
    )


def test_listener_start_hint_says_it_is_retried_and_what_to_check() -> None:
    """A listener start-up failure is not a configuration error, so it has its own fixed hint."""
    assert main_module._LISTENER_START_HINT == (
        "the exporter exits 1 so its service manager retries it; check that the named address "
        "and port are free and any named TLS files are readable"
    )


def test_internal_errors_have_a_fixed_hint_pointing_at_the_traceback_line() -> None:
    hint = main_module._ERROR_HINTS["internal"]
    assert all(word in hint for word in ("unexpected", "ERROR line", "traceback", "report"))


def test_log_fields_carry_counts_and_fixed_hints_only(caplog: pytest.LogCaptureFixture) -> None:
    """No hosts, client IDs, group/topic names or secrets in the log line."""
    ctx, log = _ctx(), main_module.CollectionLog()
    for error_class in ("offset_stream", "watermark", "connectivity", "auth", "calculation"):
        ctx.cycle_state.record_error(error_class)
    with caplog.at_level(logging.INFO):
        log.observe(_result(CycleOutcome.PARTIAL, [KeyState.STALE]), ctx, now=0.0)  # type: ignore[arg-type]
    (record,) = _records(caplog)
    extras = {k for k in record.__dict__ if k in _EXPECTED_FIELDS}
    assert extras == _EXPECTED_FIELDS
    assert set(record.hints) == set(record.new_errors)
    assert all(isinstance(v, int) for v in record.new_errors.values())
    assert set(record.hints.values()) <= set(main_module._ERROR_HINTS.values())  # fixed text only


def test_json_output_keeps_every_field_unredacted(caplog: pytest.LogCaptureFixture) -> None:
    """Through the real formatter: redaction masks names containing "key", so no field
    may be named like one (a `stale_keys` field would always read REDACTED)."""
    ctx, log = _ctx(fresh=34), main_module.CollectionLog()
    ctx.cycle_state.record_error("offset_stream")
    with caplog.at_level(logging.INFO):
        log.observe(_result(CycleOutcome.PARTIAL, [KeyState.STALE]), ctx, now=0.0)  # type: ignore[arg-type]
    (record,) = _records(caplog)
    payload = json.loads(JsonFormatter().format(record))
    assert "REDACTED" not in json.dumps(payload)
    assert payload["stale_partitions"] == 1
    assert payload["offsets_partitions_fresh"] == 34
