"""Unit tests for entry-point startup and shutdown orchestration."""

from __future__ import annotations

import http.client
import json
import logging
import socket
import threading
import time
from pathlib import Path
from typing import Any

import pytest
from confluent_kafka import KafkaError, KafkaException, TopicPartition
from conftest import BarrierAdmin, Tls, client_context, scrape, wait_for_port

from kafka_lag_age_exporter import __main__ as main_module
from kafka_lag_age_exporter.barrier import BarrierState
from kafka_lag_age_exporter.config import Settings
from kafka_lag_age_exporter.cycle import CycleContext, CycleState
from kafka_lag_age_exporter.probes import Heartbeat, MonitoredThread
from kafka_lag_age_exporter.state import StreamState
from kafka_lag_age_exporter.watermarks import WatermarkCollectorState


def _settings(**overrides: Any) -> Settings:
    values: dict[str, Any] = {
        "cluster_name": "test-cluster",
        "monitoring_group_id": "__exporter",
        "collection_interval_seconds": 15,
        "offsets_catchup_timeout_seconds": 2.0,
        "watermark_request_timeout_ms": 3000,
        "watermark_collection_deadline_seconds": 2.0,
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
        "state_gc_cycles": 2,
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
    return Settings(**values)


class _FakeTopicMetadata:
    def __init__(self, partition_ids: list[int]) -> None:
        self.partitions = {p: object() for p in partition_ids}
        self.error = None  # librdkafka's TopicMetadata.error is None on success


class _FakeClusterMetadata:
    def __init__(self, topic: str, partition_ids: list[int]) -> None:
        self.topics = {topic: _FakeTopicMetadata(partition_ids)}


class _FakeConsumer:
    """A single-partition monitoring consumer that never yields records.

    `stop_on_nth_watermark_call`, together with `.stop`, simulates a SIGTERM arriving mid-cycle:
    it sets the stop event as a side effect of the Nth `get_watermark_offsets()` call (the 1st is
    startup assignment, later ones are barrier queries), rather than requiring a real signal.
    """

    def __init__(self, stop_on_nth_watermark_call: int | None = None) -> None:
        self._stop_on = stop_on_nth_watermark_call
        self._watermark_calls = 0
        self.stop: threading.Event | None = None
        self.closed = False

    def list_topics(self, topic: str | None = None, timeout: float = -1) -> Any:
        return _FakeClusterMetadata(topic or "", [0])

    def assign(self, partitions: list[TopicPartition]) -> None:
        pass

    def get_watermark_offsets(
        self, tp: TopicPartition, timeout: float = -1, cached: bool = False
    ) -> tuple[int, int]:
        self._watermark_calls += 1
        if self._stop_on is not None and self._watermark_calls == self._stop_on and self.stop:
            self.stop.set()
        return (0, 0)

    def consume(self, num_messages: int, timeout: float) -> list[Any]:
        return []

    def close(self) -> None:
        self.closed = True


class _FakeAdminClient:
    def list_offsets(self, *args: Any, **kwargs: Any) -> dict[Any, Any]:
        raise AssertionError("no monitored keys; list_offsets should not be called")


def _ctx(consumer: Any, admin: Any, settings: Settings) -> CycleContext:
    return CycleContext(
        consumer=consumer,
        admin=BarrierAdmin(consumer, admin) if admin is not None else None,
        state=StreamState(max_group_partitions=10),
        applied_position={0: 0},
        barrier_state=BarrierState(),
        watermark_state=WatermarkCollectorState(),
        cycle_state=CycleState(),
        settings=settings,
    )


def test_assign_until_connected_retries_past_kafka_being_unavailable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Kafka unreachable at startup is retried, never a process exit; each failure is a
    classified connectivity error."""
    ctx = _ctx(consumer=None, admin=None, settings=_settings(collection_interval_seconds=0.01))
    attempts: list[int] = []

    def flaky_assign(_ctx: CycleContext) -> None:
        attempts.append(1)
        if len(attempts) < 3:
            raise KafkaException(KafkaError(KafkaError._TRANSPORT))

    monkeypatch.setattr(main_module, "assign_partitions", flaky_assign)

    assert main_module.assign_until_connected(ctx, threading.Event()) is True
    assert len(attempts) == 3
    assert ctx.cycle_state.collection_errors_total.get("connectivity") == 2


def test_assign_until_connected_classifies_authorization_failures_as_auth(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A missing ACL at startup is an `auth` error, not `connectivity`."""
    ctx = _ctx(consumer=None, admin=None, settings=_settings(collection_interval_seconds=0.01))
    attempts: list[int] = []

    def denied_then_ok(_ctx: CycleContext) -> None:
        attempts.append(1)
        if len(attempts) == 1:
            raise KafkaException(KafkaError(KafkaError.TOPIC_AUTHORIZATION_FAILED))

    monkeypatch.setattr(main_module, "assign_partitions", denied_then_ok)

    assert main_module.assign_until_connected(ctx, threading.Event()) is True
    assert ctx.cycle_state.collection_errors_total.get("auth") == 1
    assert ctx.cycle_state.collection_errors_total.get("connectivity") is None


def test_assign_until_connected_gives_up_only_when_stopped(monkeypatch: pytest.MonkeyPatch) -> None:
    ctx = _ctx(consumer=None, admin=None, settings=_settings(collection_interval_seconds=0.01))
    stop = threading.Event()

    def always_fails(_ctx: CycleContext) -> None:
        stop.set()
        raise KafkaException(KafkaError(KafkaError._TRANSPORT))

    monkeypatch.setattr(main_module, "assign_partitions", always_fails)

    assert main_module.assign_until_connected(ctx, stop) is False


def test_build_publisher_initial_values_are_not_ready() -> None:
    publisher = main_module.build_publisher(_settings())

    assert publisher.business_metrics_available is False
    assert publisher.business_metrics_stale is False
    assert publisher.last_outcome is None
    assert publisher.bootstrap_complete is False
    assert publisher.is_ready(0.0) is False


def test_run_cycles_never_starts_a_cycle_once_stop_is_set() -> None:
    stop = threading.Event()
    stop.set()
    ctx = _ctx(_FakeConsumer(), _FakeAdminClient(), _settings())
    publisher = main_module.build_publisher(_settings())
    heartbeat = Heartbeat()

    main_module.run_cycles(ctx, publisher, stop, main_module.ExporterHealth(), heartbeat)

    assert publisher.last_outcome is None
    assert heartbeat.is_fresh(time.monotonic(), max_age_seconds=60.0) is False


def test_run_cycles_logs_bootstrap_complete_exactly_once(
    caplog: pytest.LogCaptureFixture,
) -> None:
    stop = threading.Event()
    consumer = _FakeConsumer(stop_on_nth_watermark_call=1)
    consumer.stop = stop
    ctx = _ctx(consumer, _FakeAdminClient(), _settings())
    publisher = main_module.build_publisher(_settings())
    health = main_module.ExporterHealth()
    heartbeat = Heartbeat()

    with caplog.at_level(logging.INFO, logger=main_module.__name__):
        main_module.run_cycles(ctx, publisher, stop, health, heartbeat)

    assert publisher.last_outcome is not None
    complete_logs = [r for r in caplog.records if r.message == "bootstrap complete"]
    assert len(complete_logs) == 1
    assert health.last_success_at is not None
    assert health.collection_duration.count == 1
    assert heartbeat.is_fresh(time.monotonic(), max_age_seconds=60.0) is True


def test_run_cycles_logs_progress_before_bootstrap_completes(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """Progress is logged every 30 s while still bootstrapping."""
    stop = threading.Event()

    class _AlwaysFailingConsumer:
        def get_watermark_offsets(
            self, tp: TopicPartition, timeout: float = -1, cached: bool = False
        ) -> tuple[int, int]:
            stop.set()  # one cycle only, like a SIGTERM arriving mid-cycle
            raise KafkaException("simulated failure")

        def close(self) -> None:
            pass

    ctx = _ctx(_AlwaysFailingConsumer(), _FakeAdminClient(), _settings())
    publisher = main_module.build_publisher(_settings())
    health = main_module.ExporterHealth()
    heartbeat = Heartbeat()

    # `run_cycles`'s own three calls: outer `started_at`, tick's `tick_started_at` (also the
    # heartbeat beat, reusing the same reading), tick's `now`.
    fake_times = iter([0.0, 0.0, 40.0])
    monkeypatch.setattr(main_module.time, "monotonic", lambda: next(fake_times))

    with caplog.at_level(logging.INFO, logger=main_module.__name__):
        main_module.run_cycles(ctx, publisher, stop, health, heartbeat)

    assert publisher.last_outcome is not None
    progress_logs = [r for r in caplog.records if r.message == "bootstrap progress"]
    assert len(progress_logs) == 1
    assert progress_logs[0].elapsed_seconds == 40.0
    assert health.collection_failures_total == 1
    assert heartbeat.is_fresh(0.0, max_age_seconds=0.0) is True


class _RecordingClient:
    def __init__(self) -> None:
        self.closed = False

    def close(self) -> None:
        self.closed = True


def test_shutdown_shares_one_deadline_across_both_joins_and_closes_the_consumer() -> None:
    """Both the stuck scheduler and poll threads together must not exceed one `timeout_seconds`
    budget (one 10 s shutdown bound), not up to double it from two independent per-join waits."""
    stop = threading.Event()
    poll_stop = threading.Event()
    consumer = _RecordingClient()
    scheduler_blocker = threading.Event()  # simulates a cycle that never finishes on its own
    poll_blocker = threading.Event()  # simulates a poll loop stuck in a slow `consume()`
    scheduler_thread = threading.Thread(target=scheduler_blocker.wait)
    poll_thread = threading.Thread(target=poll_blocker.wait)
    scheduler_thread.start()
    poll_thread.start()

    started = time.monotonic()
    main_module.shutdown(
        stop=stop,
        handles=main_module.ServeHandles(
            scheduler_thread=scheduler_thread, poll_stop=poll_stop, poll_thread=poll_thread
        ),
        consumer=consumer,  # type: ignore[arg-type]
        timeout_seconds=0.1,
    )
    elapsed = time.monotonic() - started

    assert stop.is_set()
    assert poll_stop.is_set()
    assert consumer.closed
    assert elapsed < 0.2  # one shared 0.1s deadline, not 0.1s per join (~0.2s if doubled)

    scheduler_blocker.set()
    poll_blocker.set()
    scheduler_thread.join()
    poll_thread.join()


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _tls_settings(tls: Tls, **overrides: Any) -> Settings:
    values: dict[str, Any] = {
        "metrics_tls_cert_file": str(tls.server_cert),
        "metrics_tls_key_file": str(tls.server_key),
        "metrics_client_ca_file": str(tls.client_ca_cert),
    }
    values.update(overrides)
    return _settings(**values)


def _probe_get(port: int, path: str) -> tuple[int, bytes]:
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5.0)
    try:
        conn.request("GET", path)
        response = conn.getresponse()
        return response.status, response.read()
    finally:
        conn.close()


def test_serve_runs_one_cycle_then_shuts_down_cleanly(tls: Tls) -> None:
    stop = threading.Event()
    consumer = _FakeConsumer(stop_on_nth_watermark_call=2)
    consumer.stop = stop
    admin = BarrierAdmin(consumer, _FakeAdminClient())
    settings = _tls_settings(tls, metrics_port=0, probe_port=0)

    exit_code = main_module.serve(settings, consumer, admin, stop=stop)  # type: ignore[arg-type]

    assert exit_code == 0
    assert consumer.closed


def test_serve_wires_working_probe_and_metrics_listeners(tls: Tls) -> None:
    """`serve()` starts real `ProbeServer`/`MetricsServer` instances backed by the poll,
    scheduler, and metrics serving-loop heartbeats, and stops them on shutdown."""
    stop = threading.Event()
    consumer = _FakeConsumer()  # never auto-stops; the test drives `stop` itself
    admin = BarrierAdmin(consumer, _FakeAdminClient())
    metrics_port, probe_port = _free_port(), _free_port()
    settings = _tls_settings(tls, metrics_port=metrics_port, probe_port=probe_port)

    serve_thread = threading.Thread(
        target=main_module.serve, args=(settings, consumer, admin, stop)
    )
    serve_thread.start()
    try:
        wait_for_port(probe_port)
        wait_for_port(metrics_port)

        healthz_status, healthz_body = _probe_get(probe_port, "/healthz")
        assert (healthz_status, healthz_body) == (200, b"ok")

        # `/readyz` reflects `publisher.is_ready()`, which a fake single-partition consumer whose
        # watermark never advances past 0 can legitimately satisfy on its very first cycle — this
        # test only proves the wiring reaches a real `Publisher`, not a particular readiness value.
        readyz_status, readyz_body = _probe_get(probe_port, "/readyz")
        assert (readyz_status, readyz_body) in ((200, b"ok"), (503, b"not ready"))

        context = client_context(tls.server_ca_cert, tls.client_cert, tls.client_key)
        metrics_status, metrics_body = scrape(metrics_port, context)
        assert metrics_status == 200
        assert b"kafka_lag_age_exporter_up 1.0" in metrics_body
    finally:
        stop.set()
        serve_thread.join(timeout=10.0)
        assert not serve_thread.is_alive()
    assert consumer.closed


def test_build_probe_server_healthz_needs_all_three_required_threads() -> None:
    settings = _settings(probe_port=0)
    publisher = main_module.build_publisher(settings)

    class _Thread:
        def __init__(self) -> None:
            self.alive = True

        def is_alive(self) -> bool:
            return self.alive

    class _Metrics:
        def __init__(self) -> None:
            self.alive = True

        def is_alive(self) -> bool:
            return self.alive

    poll_thread, scheduler_thread, metrics_server = _Thread(), _Thread(), _Metrics()
    poll_heartbeat, scheduler_heartbeat, metrics_heartbeat = Heartbeat(), Heartbeat(), Heartbeat()
    now = time.monotonic()
    for heartbeat in (poll_heartbeat, scheduler_heartbeat, metrics_heartbeat):
        heartbeat.beat(now)

    required_threads = (
        MonitoredThread(poll_thread, poll_heartbeat),  # type: ignore[arg-type]
        MonitoredThread(scheduler_thread, scheduler_heartbeat),  # type: ignore[arg-type]
        MonitoredThread(metrics_server, metrics_heartbeat),  # type: ignore[arg-type]
    )
    threads_started = threading.Event()
    probe_server = main_module._build_probe_server(
        settings, publisher, required_threads, threads_started
    )
    probe_server.start()
    try:
        # During startup only the already-running metrics listener is checked; the
        # not-yet-started poll/scheduler threads don't fail liveness (Kafka may be down).
        poll_thread.alive = False
        assert _probe_get(probe_server.port, "/healthz") == (200, b"ok")
        metrics_server.alive = False
        assert _probe_get(probe_server.port, "/healthz") == (503, b"not ready")
        metrics_server.alive = True
        poll_thread.alive = True

        threads_started.set()
        assert _probe_get(probe_server.port, "/healthz") == (200, b"ok")

        metrics_server.alive = False
        assert _probe_get(probe_server.port, "/healthz") == (503, b"not ready")
        metrics_server.alive = True

        # publisher never published a cycle, so it is never ready
        assert _probe_get(probe_server.port, "/readyz") == (503, b"not ready")
    finally:
        probe_server.stop()


@pytest.mark.parametrize(
    ("env", "named"),
    [
        ({}, "CLUSTER_NAME"),
        (
            {"CLUSTER_NAME": "c", "COLLECTION_INTERVAL_SECONDS": "soon"},
            "COLLECTION_INTERVAL_SECONDS",
        ),
    ],
)
def test_invalid_configuration_is_one_json_error_line_and_exit_code_2(
    env: dict[str, str],
    named: str,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """A config error is one structured, actionable log line, not a traceback."""
    monkeypatch.setattr(main_module.os, "environ", env)
    root = logging.getLogger()  # main() reconfigures logging: restore it for later tests
    monkeypatch.setattr(root, "handlers", list(root.handlers))
    monkeypatch.setattr(root, "level", root.level)

    assert main_module.main() == 2

    captured = capsys.readouterr()
    lines = [json.loads(line) for line in captured.out.splitlines()]
    assert len(lines) == 1
    assert lines[0]["level"] == "ERROR"
    assert lines[0]["error_class"] == "config"
    assert named in lines[0]["detail"]
    assert "Traceback" not in captured.out + captured.err


def _startup_env(tmp_path: Path) -> dict[str, str]:
    files = {}
    for name in ("cert.pem", "key.pem", "ca.pem"):
        (tmp_path / name).write_text("placeholder")
        files[name] = str(tmp_path / name)
    return {
        "CLUSTER_NAME": "c",
        "METRICS_HOST": "metrics.internal",
        "METRICS_TLS_CERT_FILE": files["cert.pem"],
        "METRICS_TLS_KEY_FILE": files["key.pem"],
        "METRICS_CLIENT_CA_FILE": files["ca.pem"],
        "PROBE_HOST": "probes.internal",
        "KAFKA_BOOTSTRAP_SERVERS": "broker:9092",
        "COLLECTION_INTERVAL_SECONDS": "30",
        "MAX_PAIR_SKEW_SECONDS": "10",
        "ALLOW_PAIR_SKEW_BELOW_RECOMMENDED": "true",
    }


def test_settings_load_once_and_the_skew_warning_is_one_json_line(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Logging is set up before settings load, so load-time warnings are structured."""
    monkeypatch.setattr(main_module.os, "environ", _startup_env(tmp_path))
    root = logging.getLogger()  # main() reconfigures logging: restore it for later tests
    monkeypatch.setattr(root, "handlers", list(root.handlers))
    monkeypatch.setattr(root, "level", root.level)
    loads: list[Settings] = []
    real_load = main_module.config.load_settings

    def counting_load(env: Any) -> Settings:
        loads.append(real_load(env))
        return loads[-1]

    monkeypatch.setattr(main_module.config, "load_settings", counting_load)
    monkeypatch.setattr(main_module.offsets_stream, "create_consumer", lambda _p: object())
    monkeypatch.setattr(main_module, "AdminClient", lambda _p: object())
    monkeypatch.setattr(main_module, "serve", lambda *_args: 0)

    assert main_module.main() == 0

    assert len(loads) == 1
    captured = capsys.readouterr()
    skew_lines = [line for line in (captured.out + captured.err).splitlines() if "SKEW" in line]
    assert len(skew_lines) == 1
    payload = json.loads(skew_lines[0])
    assert payload["level"] == "WARNING"
    assert payload["setting"] == "MAX_PAIR_SKEW_SECONDS"


@pytest.mark.parametrize(
    ("kafka_env", "named", "value"),
    [
        ({"KAFKA_SSL_CA_LOCATON": "/x"}, "ssl.ca.locaton", "/x"),
        ({"KAFKA_SESSION_TIMEOUT_MS": "abc"}, "session.timeout.ms", "abc"),
        ({"KAFKA_SECURITY_PROTOCOL": "weird"}, "security.protocol", "weird"),
        ({"KAFKA_FETCH_MAX_BYTES": "-5"}, "fetch.max.bytes", "-5"),
        (
            {"KAFKA_SECURITY_PROTOCOL": "ssl", "KAFKA_SSL_CA_LOCATION": "/nonexistent/x"},
            "ssl.ca.location",
            "/nonexistent/x",
        ),
        (
            {"KAFKA_ENABLE_SSL_CERTIFICATE_VERIFICATION": "maybe"},
            "enable.ssl.certificate.verification",
            "maybe",
        ),
    ],
    ids=["unknown-name", "bad-int", "bad-enum", "out-of-range", "bad-ca-path", "bad-bool"],
)
def test_rejected_kafka_property_is_one_json_error_line_and_exit_code_2(
    kafka_env: dict[str, str],
    named: str,
    value: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """A property the Kafka client rejects is a config error naming it, never its value."""
    monkeypatch.setattr(main_module.os, "environ", {**_startup_env(tmp_path), **kafka_env})
    root = logging.getLogger()  # main() reconfigures logging: restore it for later tests
    monkeypatch.setattr(root, "handlers", list(root.handlers))
    monkeypatch.setattr(root, "level", root.level)
    monkeypatch.setattr(main_module, "serve", lambda *_args: 0)

    assert main_module.main() == 2

    captured = capsys.readouterr()
    lines = [json.loads(line) for line in captured.out.splitlines()]
    errors = [line for line in lines if line["level"] == "ERROR"]
    assert len(errors) == 1
    assert errors[0]["error_class"] == "config"
    assert named in errors[0]["detail"]
    assert value not in json.dumps({k: v for k, v in errors[0].items() if k != "timestamp"})
    assert "Traceback" not in captured.out + captured.err


def test_rejected_kafka_property_not_named_in_the_message_gets_a_generic_detail(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(main_module.os, "environ", _startup_env(tmp_path))
    root = logging.getLogger()  # main() reconfigures logging: restore it for later tests
    monkeypatch.setattr(root, "handlers", list(root.handlers))
    monkeypatch.setattr(root, "level", root.level)

    def rejecting_admin(_properties: dict[str, str]) -> Any:
        raise KafkaException(KafkaError(KafkaError._INVALID_ARG, "echoed secret-value"))

    monkeypatch.setattr(main_module.offsets_stream, "create_consumer", lambda _p: object())
    monkeypatch.setattr(main_module, "AdminClient", rejecting_admin)

    assert main_module.main() == 2

    captured = capsys.readouterr()
    errors = [json.loads(line) for line in captured.out.splitlines() if '"ERROR"' in line]
    assert len(errors) == 1
    assert errors[0]["detail"] == "a Kafka client property was rejected"
    assert "secret-value" not in captured.out + captured.err


def _listener_env(tls: Tls, tmp_path: Path, **overrides: str) -> dict[str, str]:
    return {
        **_startup_env(tmp_path),
        "METRICS_HOST": "127.0.0.1",
        "METRICS_PORT": str(_free_port()),
        "METRICS_TLS_CERT_FILE": str(tls.server_cert),
        "METRICS_TLS_KEY_FILE": str(tls.server_key),
        "METRICS_CLIENT_CA_FILE": str(tls.client_ca_cert),
        "PROBE_HOST": "127.0.0.1",
        "PROBE_PORT": str(_free_port()),
        **overrides,
    }


@pytest.mark.parametrize(
    ("case", "named"),
    [
        ("metrics-port-in-use", "METRICS_PORT"),
        ("probe-port-in-use", "PROBE_PORT"),
        ("metrics-host-unresolvable", "METRICS_HOST"),
        ("probe-host-unresolvable", "PROBE_HOST"),
        ("garbage-certificate", "METRICS_TLS_"),
    ],
)
def test_listener_that_cannot_start_is_one_json_error_line_and_exit_code_2(
    case: str,
    named: str,
    tls: Tls,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """A listener that cannot start is a config error naming its settings, never their values."""
    garbage = tmp_path / "garbage-cert.pem"
    garbage.write_bytes(b"\x00not a certificate\xff" * 8)
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as busy:
        busy.bind(("127.0.0.1", 0))
        busy.listen()
        busy_port = str(busy.getsockname()[1])
        overrides = {
            "metrics-port-in-use": {"METRICS_PORT": busy_port},
            "probe-port-in-use": {"PROBE_PORT": busy_port},
            "metrics-host-unresolvable": {"METRICS_HOST": "nonexistent.invalid"},
            "probe-host-unresolvable": {"PROBE_HOST": "nonexistent.invalid"},
            "garbage-certificate": {"METRICS_TLS_CERT_FILE": str(garbage)},
        }[case]
        env = _listener_env(tls, tmp_path, **overrides)
        monkeypatch.setattr(main_module.os, "environ", env)
        root = logging.getLogger()  # main() reconfigures logging: restore it for later tests
        monkeypatch.setattr(root, "handlers", list(root.handlers))
        monkeypatch.setattr(root, "level", root.level)
        consumer = _RecordingClient()
        monkeypatch.setattr(main_module.offsets_stream, "create_consumer", lambda _p: consumer)
        monkeypatch.setattr(main_module, "AdminClient", lambda _p: object())
        monkeypatch.setattr(main_module.signal, "signal", lambda *_args: None)
        assert main_module.main() == 2
    captured = capsys.readouterr()
    output = captured.out + captured.err
    errors = [json.loads(line) for line in captured.out.splitlines() if '"ERROR"' in line]
    assert len(errors) == 1
    assert errors[0]["error_class"] == "config"
    assert named in errors[0]["detail"]
    assert "Traceback" not in output
    assert not any(value in output for value in ("nonexistent.invalid", str(tmp_path)))
    error_values = json.dumps({k: v for k, v in errors[0].items() if k != "timestamp"})
    assert busy_port not in error_values
    assert consumer.closed
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as released:
        released.bind(("127.0.0.1", int(env["METRICS_PORT"])))  # no metrics listener left bound
