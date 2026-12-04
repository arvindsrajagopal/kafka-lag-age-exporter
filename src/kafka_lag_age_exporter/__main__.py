"""Entry point: startup and shutdown."""

from __future__ import annotations

import logging
import os
import signal
import ssl
import threading
import time
from collections import Counter
from dataclasses import dataclass, field
from importlib.metadata import version

import confluent_kafka
from confluent_kafka import Consumer, KafkaException
from confluent_kafka.admin import AdminClient
from prometheus_client import CollectorRegistry

from . import config, log, metrics, offsets_stream
from .barrier import BarrierState
from .clock import DurationHistogram
from .cycle import (
    CycleContext,
    CycleOutcome,
    CycleResult,
    CycleState,
    Publisher,
    Scheduler,
    run_cycle,
)
from .engine import KeyState
from .http_server import MetricsServer, MetricsServerHooks, TlsFiles
from .probes import Heartbeat, MonitoredThread, ProbeServer, healthz_ok, max_heartbeat_age_seconds
from .state import HistoryLimits, StreamState
from .watermarks import WatermarkCollectorState, classify_watermark_error

logger = logging.getLogger(__name__)

_SHUTDOWN_TIMEOUT_SECONDS = 10.0  # Finish or abandon the current cycle within this bound.
_POLL_SHUTDOWN_RESERVE_SECONDS = 2.0  # Part of that bound kept for the poll thread to stop.
_BOOTSTRAP_PROGRESS_LOG_INTERVAL_SECONDS = 30.0  # bootstrap replay progress
_DEGRADED_REPEAT_SECONDS = 60.0  # A persisting degradation is re-logged at most this often
_CONFIG_ERROR_EXIT_CODE = 2  # the usual exit code for a usage or configuration error
_LISTENER_START_EXIT_CODE = 1  # a held port or a half-written certificate can clear on restart
_LISTENER_START_HINT = (
    "the exporter exits 1 so its service manager retries it; check that the named address "
    "and port are free and any named TLS files are readable"
)
_ERROR_HINTS = {  # actionable, secret-free text per error class
    "config": "invalid configuration; the startup error names the setting",
    "auth": "TLS/SASL or ACL failure; check credentials and the README's required ACLs",
    "connectivity": "cannot reach Kafka; check the network and KAFKA_BOOTSTRAP_SERVERS",
    "offset_stream": "__consumer_offsets partitions not confirmed within "
    "OFFSETS_CATCHUP_TIMEOUT_SECONDS (leader move, slow or unreachable broker); their keys "
    "are stale this cycle",
    "watermark": "high watermark queries failed or hit WATERMARK_COLLECTION_DEADLINE_SECONDS; "
    "affected keys are unavailable this cycle",
    "calculation": "pair skew above MAX_PAIR_SKEW_SECONDS; affected keys are stale this cycle",
    "metrics_endpoint": "metrics TLS certificate reload failed; the previously loaded "
    "certificate stays in use",
    "internal": "an unexpected error in a collection cycle; see its ERROR line with the "
    "traceback frames and report it",
}


@dataclass
class CollectionLog:
    """Classified-error logs: WARNING on degradation (rate-limited), INFO on recovery.
    Counts and fixed hints only, never hosts, client IDs, group/topic names or secrets."""

    seen_errors: Counter[str] = field(default_factory=Counter)
    degraded_since: float | None = None
    degraded_classes: set[str] = field(default_factory=set)  # every class since degradation began
    last_warning_at: float = float("-inf")
    last_signature: tuple[str, tuple[str, ...]] = ("", ())

    def observe(self, result: CycleResult, ctx: CycleContext, now: float) -> None:
        errors = ctx.cycle_state.errors_snapshot()
        new_errors = errors - self.seen_errors
        self.seen_errors = errors
        if not result.bootstrap_complete:
            # Barrier timeouts are expected while replaying; auth, connectivity
            # and the rest may be why bootstrap never finishes, so they are still logged.
            new_errors.pop("offset_stream", None)
            if not new_errors:
                return
        elif result.outcome is CycleOutcome.SUCCESS and not new_errors:
            if self.degraded_since is not None:
                logger.info(
                    "collection recovered",
                    extra={"degraded_seconds": now - self.degraded_since},
                )
                self.degraded_since, self.last_signature = None, ("", ())
                self.degraded_classes.clear()
            return
        if self.degraded_since is None:
            self.degraded_since = now
        self.degraded_classes.update(new_errors)
        # Cumulative classes: a degradation whose errors come and go between cycles still
        # repeats at most once per _DEGRADED_REPEAT_SECONDS.
        signature = (result.outcome.value, tuple(sorted(self.degraded_classes)))
        if (
            signature == self.last_signature
            and now - self.last_warning_at < _DEGRADED_REPEAT_SECONDS
        ):
            return
        states = Counter(key.state for key in result.business.keys.values())
        logger.warning(
            "collection degraded",
            extra={
                "outcome": result.outcome.value,
                "new_errors": dict(sorted(new_errors.items())),
                # Not "*_keys": log redaction masks any field name containing "key".
                "stale_partitions": states[KeyState.STALE],
                "unavailable_partitions": states[KeyState.UNAVAILABLE],
                "offsets_partitions_fresh": ctx.barrier_state.last_partitions_fresh,
                "offsets_partitions_total": len(ctx.applied_position),
                "hints": {c: _ERROR_HINTS[c] for c in sorted(new_errors)},
            },
        )
        self.last_warning_at, self.last_signature = now, signature


@dataclass
class ExporterHealth:
    """Whole-cycle health bookkeeping the scheduler loop owns; `metrics.py` reads it."""

    collection_failures_total: int = 0
    last_success_at: float | None = None
    collection_duration: DurationHistogram = field(default_factory=DurationHistogram)


def log_startup_config(
    consumer_properties: dict[str, str], admin_properties: dict[str, str]
) -> None:
    """Log exporter, client, librdkafka versions and a redacted config dump."""
    confluent_kafka_version = confluent_kafka.version()
    librdkafka_version = confluent_kafka.libversion()[0]
    logger.info(
        "starting kafka-lag-age-exporter",
        extra={
            "exporter_version": version("kafka-lag-age-exporter"),
            "confluent_kafka_version": confluent_kafka_version,
            "librdkafka_version": librdkafka_version,
            "consumer_properties": log.redact_fields(consumer_properties),
            "admin_properties": log.redact_fields(admin_properties),
        },
    )


def build_context(
    settings: config.Settings, consumer: Consumer, admin: AdminClient
) -> CycleContext:
    """Build one cycle's context, `applied_position` starting empty.

    Deliberately does not assign partitions yet: startup brings the listeners up before
    connecting to Kafka, so `serve()` calls `assign_partitions` on this same context
    only after the listeners are up.
    """
    state = StreamState(
        max_group_partitions=settings.max_group_partitions,
        state_gc_cycles=settings.state_gc_cycles,
        history_limits=HistoryLimits(
            fine_history_seconds=settings.lag_age_fine_history_seconds,
            coarse_step_seconds=settings.lag_age_coarse_step_seconds,
            max_history_seconds=settings.lag_age_max_history_seconds,
        ),
    )
    return CycleContext(
        consumer=consumer,
        admin=admin,
        state=state,
        applied_position={},
        barrier_state=BarrierState(),
        watermark_state=WatermarkCollectorState(),
        cycle_state=CycleState(),
        settings=settings,
    )


def assign_partitions(ctx: CycleContext) -> None:
    """Connect to Kafka, assign every `__consumer_offsets` partition.

    The Kafka round trip runs unlocked; only the dict update is taken under `ctx.state.condition`,
    which guards `applied_position` together with the state.
    """
    initial_position = offsets_stream.assign_all_partitions(
        ctx.consumer, ctx.settings.offsets_catchup_timeout_seconds
    )
    with ctx.state.condition:
        ctx.applied_position.update(initial_position)


def assign_until_connected(ctx: CycleContext, stop: threading.Event) -> bool:
    """Retry connecting to Kafka until it succeeds (True) or `stop` is set (False).

    Kafka unreachable at startup must not end the process: it affects only `/readyz`.
    Each failure is classified: `auth` for auth codes (e.g. a missing ACL), else
    `connectivity`. The error text, which can name brokers, is not logged.
    """
    while not stop.is_set():
        try:
            assign_partitions(ctx)
            return True
        except KafkaException as exc:
            code = exc.args[0].code()
            is_auth = classify_watermark_error(code) == "auth"
            ctx.cycle_state.record_error("auth" if is_auth else "connectivity")
            logger.warning("kafka connect/assign failed; retrying", extra={"error_code": code})
            stop.wait(ctx.settings.collection_interval_seconds)
    return False


def build_publisher(settings: config.Settings) -> Publisher:
    """A fresh, not-yet-ready publisher with startup initial values."""
    return Publisher(
        fail_closed=settings.fail_closed,
        snapshot_grace_seconds=settings.snapshot_grace_seconds,
        collection_interval_seconds=settings.collection_interval_seconds,
    )


def _wait_or_stop(stop: threading.Event, seconds: float) -> None:
    stop.wait(seconds)


def run_cycles(
    ctx: CycleContext,
    publisher: Publisher,
    stop: threading.Event,
    health: ExporterHealth,
    heartbeat: Heartbeat,
) -> None:
    """Run collection cycles on the configured interval until `stop` is set.

    Logs bootstrap progress and completion, then classified errors; never
    starts a cycle once `stop` is set. Updates `health` for the exporter health metrics.
    Beats `heartbeat` once per tick regardless of the cycle's outcome.
    """
    started_at = time.monotonic()
    last_progress_log_at = started_at
    logged_complete = False
    collection_log = CollectionLog()

    def tick() -> None:
        nonlocal last_progress_log_at, logged_complete
        if stop.is_set():
            return
        tick_started_at = time.monotonic()
        heartbeat.beat(tick_started_at)
        result = run_cycle(ctx)
        publisher.publish(result)
        now = time.monotonic()
        health.collection_duration.observe(now - tick_started_at)
        if result.outcome is CycleOutcome.FAILURE:
            health.collection_failures_total += 1
        elif result.outcome.succeeded:
            health.last_success_at = now
        collection_log.observe(result, ctx, now)
        if result.bootstrap_complete and not logged_complete:
            logger.info(
                "bootstrap complete",
                extra={
                    "duration_seconds": now - started_at,
                    "records_processed_total": ctx.state.records_processed_total,
                },
            )
            logged_complete = True
        elif (
            not result.bootstrap_complete
            and now - last_progress_log_at >= _BOOTSTRAP_PROGRESS_LOG_INTERVAL_SECONDS
        ):
            logger.info(
                "bootstrap progress",
                extra={
                    "elapsed_seconds": now - started_at,
                    "records_processed_total": ctx.state.records_processed_total,
                },
            )
            last_progress_log_at = now

    logger.info("bootstrap starting")
    scheduler = Scheduler(
        interval_seconds=ctx.settings.collection_interval_seconds,
        wait=lambda seconds: _wait_or_stop(stop, seconds),
    )
    while not stop.is_set():
        scheduler.run_once(tick)


@dataclass
class ServeHandles:
    """Everything `shutdown()` stops, bundled to keep its argument count down."""

    scheduler_thread: threading.Thread
    poll_stop: threading.Event
    poll_thread: threading.Thread
    probe_server: ProbeServer | None = None
    metrics_server: MetricsServer | None = None


def shutdown(
    *,
    stop: threading.Event,
    handles: ServeHandles,
    consumer: Consumer,
    timeout_seconds: float = _SHUTDOWN_TIMEOUT_SECONDS,
    poll_reserve_seconds: float = _POLL_SHUTDOWN_RESERVE_SECONDS,
) -> None:
    """Stop cycle and poll thread; close the consumer once the poll thread exits; stop listeners."""
    stop.set()
    deadline = time.monotonic() + timeout_seconds
    handles.scheduler_thread.join(timeout=max(0.0, timeout_seconds - poll_reserve_seconds))
    handles.poll_stop.set()
    handles.poll_thread.join(timeout=max(0.0, deadline - time.monotonic()))
    if handles.poll_thread.is_alive():
        # Closing the consumer while the poll thread is still inside a consumer call is unsafe.
        logger.warning(
            "poll thread did not stop in time; consumer close skipped",
            extra={"timeout_seconds": timeout_seconds},
        )
    else:
        consumer.close()
    if handles.metrics_server is not None:
        handles.metrics_server.stop()
    if handles.probe_server is not None:
        handles.probe_server.stop()
    logger.info("shutdown complete")


def _build_probe_server(
    settings: config.Settings,
    publisher: Publisher,
    required_threads: tuple[MonitoredThread, ...],
    threads_started: threading.Event,
) -> ProbeServer:
    """`/healthz` from the three required threads' heartbeats, `/readyz` from readiness."""
    max_age = max_heartbeat_age_seconds(settings.collection_interval_seconds)

    # The metrics listener (last of the required threads) starts before Kafka connect/assign.
    startup_threads = required_threads[-1:]

    def healthz() -> bool:
        # During startup (Kafka connect and assignment, retried indefinitely) only the already
        # running listener is checked; liveness must never fail because Kafka is unavailable.
        threads = required_threads if threads_started.is_set() else startup_threads
        return healthz_ok(threads, time.monotonic(), max_age)

    def readyz() -> bool:
        return publisher.is_ready(time.monotonic())

    return ProbeServer((settings.probe_host, settings.probe_port), healthz=healthz, readyz=readyz)


def _build_metrics_server(
    settings: config.Settings,
    ctx: CycleContext,
    publisher: Publisher,
    health: ExporterHealth,
    heartbeat: Heartbeat,
) -> MetricsServer:
    """Load the TLS files and bind the `/metrics` listener, not yet serving."""
    registry = CollectorRegistry()
    registry.register(
        metrics.BusinessCollector(
            publisher, settings.cluster_name, settings.diagnostic_metrics_enabled
        )
    )
    registry.register(metrics.HealthCollector(ctx, publisher, health))
    return MetricsServer(
        bind_address=(settings.metrics_host, settings.metrics_port),
        tls_files=TlsFiles(
            cert_file=settings.metrics_tls_cert_file,
            key_file=settings.metrics_tls_key_file,
            client_ca_file=settings.metrics_client_ca_file,
        ),
        reload_interval_seconds=settings.metrics_tls_reload_interval_seconds,
        registry=registry,
        hooks=MetricsServerHooks(
            on_reload_failure=lambda: ctx.cycle_state.record_error("metrics_endpoint"),
            on_iteration=lambda: heartbeat.beat(time.monotonic()),
        ),
    )


def _log_config_error(detail: str) -> int:
    """Log one structured config error and return the configuration-error exit code."""
    logger.error(
        "invalid configuration",
        extra={"error_class": "config", "detail": detail, "hint": _ERROR_HINTS["config"]},
    )
    return _CONFIG_ERROR_EXIT_CODE


def _listener_start_failed(consumer: Consumer, detail: str) -> int:
    """Close the unused consumer and log one listener error naming the settings, never values."""
    consumer.close()
    # The exception text can name hosts or file paths, so only the fixed detail is logged.
    logger.error("listener could not start", extra={"detail": detail, "hint": _LISTENER_START_HINT})
    return _LISTENER_START_EXIT_CODE


def serve(
    settings: config.Settings,
    consumer: Consumer,
    admin: AdminClient,
    stop: threading.Event | None = None,
) -> int:
    """Run the exporter until `stop` fires, then shut down.

    Installing a SIGTERM handler that sets `stop` is `main()`'s job, not this function's: `serve()`
    only orchestrates thread lifecycle, so it can run (and be driven to a stop) from any thread,
    including a test's own background thread — `signal.signal()` only works on the main thread.
    """
    stop = stop if stop is not None else threading.Event()
    ctx = build_context(settings, consumer, admin)
    publisher = build_publisher(settings)
    health = ExporterHealth()
    poll_heartbeat = Heartbeat()
    scheduler_heartbeat = Heartbeat()
    metrics_heartbeat = Heartbeat()

    poll_stop = threading.Event()
    poll_thread = threading.Thread(
        target=offsets_stream.run,
        args=(
            offsets_stream.PollContext(consumer, ctx.state, ctx.applied_position, settings),
            poll_stop,
        ),
        kwargs={"on_iteration": lambda: poll_heartbeat.beat(time.monotonic())},
        daemon=True,
        name="offsets-stream",
    )
    scheduler_thread = threading.Thread(
        target=run_cycles,
        args=(ctx, publisher, stop, health, scheduler_heartbeat),
        daemon=True,
        name="cycle-scheduler",
    )

    try:
        metrics_server = _build_metrics_server(settings, ctx, publisher, health, metrics_heartbeat)
    except ssl.SSLError:
        return _listener_start_failed(consumer, "METRICS_TLS_* files could not be loaded")
    except OSError, OverflowError:
        return _listener_start_failed(
            consumer, "metrics listener could not bind METRICS_HOST/METRICS_PORT"
        )
    required_threads = (
        MonitoredThread(poll_thread, poll_heartbeat),
        MonitoredThread(scheduler_thread, scheduler_heartbeat),
        MonitoredThread(metrics_server, metrics_heartbeat),
    )
    threads_started = threading.Event()
    try:
        probe_server = _build_probe_server(settings, publisher, required_threads, threads_started)
    except OSError, OverflowError:
        metrics_server.close()
        return _listener_start_failed(
            consumer, "probe listener could not bind PROBE_HOST/PROBE_PORT"
        )

    # The listeners start before Kafka is connected, so `/healthz` and
    # `/readyz` are reachable (reporting not-ready) throughout the connect/assign call below,
    # not connection-refused.
    metrics_heartbeat.beat(time.monotonic())  # covers the gap before its first serving-loop beat
    probe_server.start()
    metrics_server.start()
    if not assign_until_connected(ctx, stop):
        # Stopped while still connecting: no poll/scheduler thread was ever started.
        consumer.close()
        metrics_server.stop()
        probe_server.stop()
        return 0
    # Initial beats close the gap between each thread starting and its first loop beat.
    started_at = time.monotonic()
    for heartbeat in (poll_heartbeat, scheduler_heartbeat, metrics_heartbeat):
        heartbeat.beat(started_at)
    poll_thread.start()
    scheduler_thread.start()
    threads_started.set()
    stop.wait()

    shutdown(
        stop=stop,
        handles=ServeHandles(
            scheduler_thread=scheduler_thread,
            poll_stop=poll_stop,
            poll_thread=poll_thread,
            probe_server=probe_server,
            metrics_server=metrics_server,
        ),
        consumer=consumer,
    )
    return 0


def _rejected_property_detail(message: str, names: set[str]) -> str:
    """Name the configured property the client's error message mentions, never its value."""
    # Longest first, so `sasl.mechanisms` wins over its prefix `sasl.mechanism`.
    named = [name for name in sorted(names, key=lambda name: (-len(name), name)) if name in message]
    if not named:
        return "a Kafka client property was rejected"
    return f"Kafka client rejected property {named[0]}"


def main() -> int:
    """Load configuration, connect to Kafka, and run until SIGTERM."""
    env = os.environ
    # JSON logging first, so warnings raised while loading settings are structured too.
    log.configure_logging(logging.INFO)
    try:
        settings = config.load_settings(env)
        consumer_properties, admin_properties = config.build_kafka_client_properties(
            env, settings.monitoring_group_id
        )
    except config.ConfigError as exc:
        # One structured, actionable line (the message names the setting), no traceback.
        return _log_config_error(str(exc))
    logging.getLogger().setLevel(logging.getLevelNamesMapping()[settings.log_level])
    log_startup_config(consumer_properties, admin_properties)
    names = {*consumer_properties, *admin_properties}
    # The library raises TypeError/ValueError, not KafkaException, for some rejected values
    # (a callback property given as a string). Its message can echo the rejected value, so only
    # a configured name is logged.
    try:
        consumer = offsets_stream.create_consumer(consumer_properties)
    except (KafkaException, TypeError, ValueError) as exc:
        return _log_config_error(_rejected_property_detail(str(exc), names))
    try:
        admin = AdminClient(dict(admin_properties))
    except (KafkaException, TypeError, ValueError) as exc:
        consumer.close()
        return _log_config_error(_rejected_property_detail(str(exc), names))
    stop = threading.Event()
    signal.signal(signal.SIGTERM, lambda *_args: stop.set())
    return serve(settings, consumer, admin, stop)


if __name__ == "__main__":
    raise SystemExit(main())
