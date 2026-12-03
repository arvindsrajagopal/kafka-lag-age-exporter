"""Settings + Kafka pass-through."""

from __future__ import annotations

import logging
import math
import re
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path

logger = logging.getLogger(__name__)

_MAX_HISTORY_LIMIT_SECONDS = 604800  # 7 days
_MAX_HISTORY_ENTRIES = 2000  # keeps per-topic-partition history memory bounded
_LOG_LEVELS = ("DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL")


class ConfigError(Exception):
    """Raised when a setting is missing or fails validation."""


@dataclass(frozen=True, slots=True)
class Settings:
    """Validated exporter settings."""

    cluster_name: str
    monitoring_group_id: str
    collection_interval_seconds: float
    offsets_catchup_timeout_seconds: float
    watermark_request_timeout_ms: int
    watermark_collection_deadline_seconds: float
    watermark_batch_size: int
    max_watermark_batches_in_flight: int
    max_pair_skew_seconds: float
    allow_pair_skew_below_recommended: bool
    fail_closed: bool
    snapshot_grace_seconds: float
    lag_age_fine_history_seconds: float
    lag_age_coarse_step_seconds: float
    lag_age_max_history_seconds: float
    max_group_partitions: int
    state_gc_cycles: int
    group_allowlist: tuple[re.Pattern[str], ...]
    group_denylist: tuple[re.Pattern[str], ...]
    topic_allowlist: tuple[re.Pattern[str], ...]
    topic_denylist: tuple[re.Pattern[str], ...]
    diagnostic_metrics_enabled: bool
    metrics_host: str
    metrics_port: int
    metrics_tls_cert_file: str
    metrics_tls_key_file: str
    metrics_client_ca_file: str
    metrics_tls_reload_interval_seconds: float
    probe_host: str
    probe_port: int
    log_level: str


def _require(env: Mapping[str, str], name: str) -> str:
    value = env.get(name)
    if not value:
        raise ConfigError(f"{name} is required")
    return value


def _parse_bool(env: Mapping[str, str], name: str, default: bool) -> bool:
    raw = env.get(name)
    if raw is None:
        return default
    lowered = raw.strip().lower()
    if lowered == "true":
        return True
    if lowered == "false":
        return False
    raise ConfigError(f"{name} must be 'true' or 'false', got {raw!r}")


# Fixed bounds, checked as soon as a setting is parsed. Bounds that depend on other settings
# are checked where those settings are combined.
_RANGES: dict[str, tuple[float, float]] = {
    "COLLECTION_INTERVAL_SECONDS": (5, 60),
    "WATERMARK_BATCH_SIZE": (100, 50000),
    "MAX_WATERMARK_BATCHES_IN_FLIGHT": (1, 32),
    "METRICS_PORT": (1, 65535),
    "PROBE_PORT": (1, 65535),
}
_MINIMUMS: dict[str, tuple[str, float]] = {
    "MAX_GROUP_PARTITIONS": (">", 0),
    "STATE_GC_CYCLES": (">=", 2),
    "METRICS_TLS_RELOAD_INTERVAL_SECONDS": (">=", 1),
    "WATERMARK_REQUEST_TIMEOUT_MS": (">", 0),
    "SNAPSHOT_GRACE_SECONDS": (">=", 0),
}


def _check_range(name: str, value: float, low: float, high: float) -> None:
    if not (low <= value <= high):
        raise ConfigError(f"{name} must be between {low} and {high}, got {value}")


def _check_bounds(name: str, value: float) -> None:
    if name in _RANGES:
        _check_range(name, value, *_RANGES[name])
    if name in _MINIMUMS:
        op, low = _MINIMUMS[name]
        if not (value > low if op == ">" else value >= low):
            raise ConfigError(f"{name} must be {op} {low}, got {value}")


def _parse_float(env: Mapping[str, str], name: str, default: float) -> float:
    raw = env.get(name)
    try:
        value = default if raw is None else float(raw)
    except ValueError as exc:
        raise ConfigError(f"{name} must be a number, got {raw!r}") from exc
    if not math.isfinite(value):
        raise ConfigError(f"{name} must be a finite number")
    _check_bounds(name, value)
    return value


def _parse_int(env: Mapping[str, str], name: str, default: int) -> int:
    raw = env.get(name)
    try:
        value = default if raw is None else int(raw)
    except ValueError as exc:
        raise ConfigError(f"{name} must be an integer, got {raw!r}") from exc
    _check_bounds(name, value)
    return value


def _parse_regex_list(env: Mapping[str, str], name: str) -> tuple[re.Pattern[str], ...]:
    """Comma-separated fully anchored regexes; matched with `re.fullmatch` by callers."""
    raw = env.get(name, "")
    patterns = []
    for part in (p.strip() for p in raw.split(",")):
        if not part:
            continue
        try:
            patterns.append(re.compile(part))
        except re.error as exc:
            raise ConfigError(f"{name} contains an invalid regex {part!r}: {exc}") from exc
    return tuple(patterns)


def _ensure_readable_file(path: str, label: str) -> None:
    file = Path(path)
    if not file.is_file():
        raise ConfigError(f"{label} ({path!r}) does not exist or is not a file")
    try:
        file.open("rb").close()
    except OSError as exc:
        raise ConfigError(f"{label} ({path!r}) is not readable: {exc}") from exc


def _check_readable_file(env: Mapping[str, str], name: str) -> str:
    path = _require(env, name)
    _ensure_readable_file(path, name)
    return path


def _load_timing(env: Mapping[str, str]) -> tuple[float, float, float, int]:
    """Interval, catchup timeout, watermark deadline and request timeout, checked to fit
    the cycle budget."""
    interval = _parse_float(env, "COLLECTION_INTERVAL_SECONDS", 15)

    catchup_timeout = _parse_float(env, "OFFSETS_CATCHUP_TIMEOUT_SECONDS", 3)
    _check_range("OFFSETS_CATCHUP_TIMEOUT_SECONDS", catchup_timeout, 1, interval / 3)

    deadline = _parse_float(env, "WATERMARK_COLLECTION_DEADLINE_SECONDS", 0.5 * interval)
    request_timeout_ms = _parse_int(env, "WATERMARK_REQUEST_TIMEOUT_MS", 3000)
    if not request_timeout_ms < deadline * 1000:
        raise ConfigError(
            f"WATERMARK_REQUEST_TIMEOUT_MS ({request_timeout_ms}) must be < "
            f"WATERMARK_COLLECTION_DEADLINE_SECONDS ({deadline}) expressed in ms "
            f"({deadline * 1000})"
        )
    budget = catchup_timeout + deadline + request_timeout_ms / 1000
    if not budget < interval:
        raise ConfigError(
            "timeout budget exceeds COLLECTION_INTERVAL_SECONDS "
            f"({interval}): OFFSETS_CATCHUP_TIMEOUT_SECONDS ({catchup_timeout}) + "
            f"WATERMARK_COLLECTION_DEADLINE_SECONDS ({deadline}) + "
            f"WATERMARK_REQUEST_TIMEOUT_MS/1000 ({request_timeout_ms / 1000}) = {budget}"
        )
    return interval, catchup_timeout, deadline, request_timeout_ms


def _load_pair_skew(env: Mapping[str, str], interval: float) -> tuple[float, bool]:
    allow_override = _parse_bool(env, "ALLOW_PAIR_SKEW_BELOW_RECOMMENDED", False)
    max_pair_skew = _parse_float(env, "MAX_PAIR_SKEW_SECONDS", max(30.0, 2 * interval))
    if max_pair_skew >= 2 * interval:
        return max_pair_skew, allow_override
    if not allow_override:
        raise ConfigError(
            f"MAX_PAIR_SKEW_SECONDS ({max_pair_skew}) must be >= 2 x "
            f"COLLECTION_INTERVAL_SECONDS ({2 * interval}) unless "
            "ALLOW_PAIR_SKEW_BELOW_RECOMMENDED=true"
        )
    logger.warning(
        "pair skew limit below the recommended minimum",
        extra={
            "setting": "MAX_PAIR_SKEW_SECONDS",
            "detail": "below 2 x COLLECTION_INTERVAL_SECONDS; allowed because "
            "ALLOW_PAIR_SKEW_BELOW_RECOMMENDED=true",
        },
    )
    return max_pair_skew, allow_override


def _load_failure_mode(env: Mapping[str, str]) -> tuple[bool, float]:
    fail_closed = _parse_bool(env, "FAIL_CLOSED", True)
    snapshot_grace = _parse_float(env, "SNAPSHOT_GRACE_SECONDS", 0)
    if not fail_closed and not snapshot_grace > 0:
        raise ConfigError(
            f"SNAPSHOT_GRACE_SECONDS must be > 0 when FAIL_CLOSED=false, got {snapshot_grace}"
        )
    return fail_closed, snapshot_grace


def lag_age_history_entry_bound(
    interval: float, fine_history: float, coarse_step: float, max_history: float
) -> int:
    """Most entries one topic-partition's watermark history can hold."""
    fine = math.ceil(fine_history / interval)
    coarse = 2 * math.ceil((max_history - fine_history) / coarse_step)
    return fine + coarse + 3


def _load_lag_age_history(env: Mapping[str, str], interval: float) -> tuple[float, float, float]:
    fine = _parse_float(env, "LAG_AGE_FINE_HISTORY_SECONDS", 3600)
    step = _parse_float(env, "LAG_AGE_COARSE_STEP_SECONDS", 900)
    maximum = _parse_float(env, "LAG_AGE_MAX_HISTORY_SECONDS", 43200)
    if not fine >= 4 * interval:
        raise ConfigError(
            "LAG_AGE_FINE_HISTORY_SECONDS must be >= 4 x COLLECTION_INTERVAL_SECONDS "
            f"({4 * interval}), got {fine}"
        )
    if fine > maximum:
        raise ConfigError(
            f"LAG_AGE_FINE_HISTORY_SECONDS ({fine}) must be <= LAG_AGE_MAX_HISTORY_SECONDS "
            f"({maximum})"
        )
    _check_range("LAG_AGE_MAX_HISTORY_SECONDS", maximum, fine, _MAX_HISTORY_LIMIT_SECONDS)
    _check_range("LAG_AGE_COARSE_STEP_SECONDS", step, interval, fine)
    bound = lag_age_history_entry_bound(interval, fine, step, maximum)
    if bound > _MAX_HISTORY_ENTRIES:
        raise ConfigError(
            "LAG_AGE_FINE_HISTORY_SECONDS, LAG_AGE_COARSE_STEP_SECONDS and "
            f"LAG_AGE_MAX_HISTORY_SECONDS allow {bound} watermark history entries per "
            f"topic-partition, above the limit of {_MAX_HISTORY_ENTRIES}; raise the coarse step "
            "or lower the maximum history"
        )
    return fine, step, maximum


_Patterns = tuple["re.Pattern[str]", ...]
_FilterLists = tuple[_Patterns, _Patterns, _Patterns, _Patterns]


def _load_filters(env: Mapping[str, str]) -> _FilterLists:
    return (
        _parse_regex_list(env, "GROUP_ALLOWLIST"),
        _parse_regex_list(env, "GROUP_DENYLIST"),
        _parse_regex_list(env, "TOPIC_ALLOWLIST"),
        _parse_regex_list(env, "TOPIC_DENYLIST"),
    )


_KAFKA_ENV_PREFIX = "KAFKA_"
_KAFKA_PROPERTIES_FILE_ENV = "KAFKA_PROPERTIES_FILE"
_DEFAULT_KAFKA_CLIENT_ID = "kafka-lag-age-exporter"

_SASL_USER_PASS_MECHANISMS = frozenset({"PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512"})

_FORCED_CONSUMER_STATIC_PROPERTIES: dict[str, str] = {
    "enable.auto.commit": "false",
    "enable.auto.offset.store": "false",
    "isolation.level": "read_committed",
    "auto.offset.reset": "earliest",
    "enable.partition.eof": "true",
}
_FORCED_CONSUMER_KEYS = frozenset({*_FORCED_CONSUMER_STATIC_PROPERTIES, "group.id"})
_FORCED_CONSUMER_ALIASES = frozenset({"auto.commit.enable"})  # librdkafka: enable.auto.commit
# Never passed to the AdminClient. Every librdkafka 2.15.1 consumer-only property (global and
# topic-level) settable as a string, i.e. all but the three callbacks; a unit test confirms each
# with the library itself. Re-check against CONFIGURATION.md on a client pin change.
_CONSUMER_ONLY_PROPERTIES = frozenset(
    {
        *_FORCED_CONSUMER_KEYS,
        "group.instance.id",
        "partition.assignment.strategy",
        "session.timeout.ms",
        "heartbeat.interval.ms",
        "group.protocol.type",
        "group.protocol",
        "group.remote.assignor",
        "coordinator.query.interval.ms",
        "max.poll.interval.ms",
        "auto.commit.interval.ms",
        "queued.min.messages",
        "queued.max.messages.kbytes",
        "fetch.wait.max.ms",
        "fetch.queue.backoff.ms",
        "fetch.message.max.bytes",
        "max.partition.fetch.bytes",
        "fetch.max.bytes",
        "fetch.min.bytes",
        "fetch.error.backoff.ms",
        "offset.store.method",
        "offset.store.path",
        "offset.store.sync.interval.ms",
        "check.crcs",
        "max.poll.records",
        "share.acknowledgement.mode",
        "auto.commit.enable",
        "consume.callback.max.messages",
    }
)
# AdminClient default, user-overridable: librdkafka's list_offsets does not refresh leader
# metadata on FENCED_LEADER_EPOCH, so after a leader move it keeps failing until the cached
# metadata expires (default 3 x 5 min). A 30 s max age bounds that to about two cycles.
_DEFAULT_ADMIN_PROPERTIES: dict[str, str] = {"metadata.max.age.ms": "30000"}


def _parse_properties_file(path: str) -> dict[str, str]:
    _ensure_readable_file(path, _KAFKA_PROPERTIES_FILE_ENV)
    properties: dict[str, str] = {}
    for line_number, line in enumerate(Path(path).read_text().splitlines(), start=1):
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        if "=" not in stripped:
            # The line is never echoed: it may be a secret-bearing value.
            raise ConfigError(
                f"{_KAFKA_PROPERTIES_FILE_ENV} ({path!r}) has a malformed line "
                f"{line_number} (expected key=value)"
            )
        key, _, value = stripped.partition("=")
        properties[key.strip()] = value.strip()
    return properties


def _load_kafka_env_properties(env: Mapping[str, str]) -> dict[str, str]:
    """`KAFKA_<NAME>` -> `<name>` lowercased with `_` -> `.`."""
    properties: dict[str, str] = {}
    for name, value in env.items():
        if name == _KAFKA_PROPERTIES_FILE_ENV or not name.startswith(_KAFKA_ENV_PREFIX):
            continue
        key = name[len(_KAFKA_ENV_PREFIX) :].lower().replace("_", ".")
        properties[key] = value
    return properties


def _load_kafka_base_properties(env: Mapping[str, str]) -> dict[str, str]:
    properties: dict[str, str] = {}
    properties_file = env.get(_KAFKA_PROPERTIES_FILE_ENV)
    if properties_file:
        properties.update(_parse_properties_file(properties_file))
    properties.update(_load_kafka_env_properties(env))
    return properties


def _validate_kafka_auth(properties: Mapping[str, str]) -> None:
    """SASL_* requires a mechanism; PLAIN/SCRAM requires credentials; no GSSAPI.

    librdkafka's canonical name is `sasl.mechanisms`; `sasl.mechanism` is its alias.
    """
    spellings = {
        name: properties[name].upper()
        for name in ("sasl.mechanism", "sasl.mechanisms")
        if name in properties
    }
    protocol = properties.get("security.protocol", "")
    for name, value in (*spellings.items(), ("security.protocol", protocol)):
        if value != value.strip():  # librdkafka gets the raw value, so it must be clean
            raise ConfigError(f"{name} has leading or trailing whitespace")
    if len(set(spellings.values())) > 1:
        raise ConfigError("sasl.mechanism and sasl.mechanisms are both set, to different values")
    name, mechanism = next(iter(spellings.items()), ("sasl.mechanism", ""))
    if mechanism == "GSSAPI":
        raise ConfigError(f"{name}=GSSAPI is not supported")
    if protocol.upper().startswith("SASL") and not mechanism:
        raise ConfigError(f"security.protocol={protocol!r} requires sasl.mechanism")
    if mechanism in _SASL_USER_PASS_MECHANISMS:
        if not properties.get("sasl.username", "").strip():
            raise ConfigError(f"{name}={mechanism} requires sasl.username")
        if not properties.get("sasl.password", "").strip():
            raise ConfigError(f"{name}={mechanism} requires sasl.password")


def _check_no_forced_property_overrides(properties: Mapping[str, str]) -> None:
    """A user-supplied value for a forced consumer property, or for librdkafka's alias of one,
    is a config error."""
    for key in properties:
        if key in _FORCED_CONSUMER_KEYS or key in _FORCED_CONSUMER_ALIASES:
            raise ConfigError(f"{key} is a forced property and may not be configured")


_TLS_VERIFICATION_OFF_VALUES: dict[str, frozenset[str]] = {
    "enable.ssl.certificate.verification": frozenset({"false", "f", "0"}),
    "ssl.endpoint.identification.algorithm": frozenset({"none"}),
}


def _check_tls_verification_kept(properties: Mapping[str, str]) -> None:
    for key, off_values in _TLS_VERIFICATION_OFF_VALUES.items():
        if properties.get(key, "").strip().lower() in off_values:
            raise ConfigError(f"{key} may not disable TLS verification")


def build_kafka_client_properties(
    env: Mapping[str, str], monitoring_group_id: str
) -> tuple[dict[str, str], dict[str, str]]:
    """Build (consumer, admin) librdkafka property dicts."""
    base = _load_kafka_base_properties(env)
    if not base.get("bootstrap.servers"):
        raise ConfigError("bootstrap.servers is required (set KAFKA_BOOTSTRAP_SERVERS)")
    _validate_kafka_auth(base)
    _check_no_forced_property_overrides(base)
    _check_tls_verification_kept(base)

    client_id = base.get("client.id", _DEFAULT_KAFKA_CLIENT_ID)
    base_without_client_id = {k: v for k, v in base.items() if k != "client.id"}

    consumer_properties = {
        **base_without_client_id,
        **_FORCED_CONSUMER_STATIC_PROPERTIES,
        "group.id": monitoring_group_id,
        "client.id": f"{client_id}-offsets",
    }
    admin_properties = {
        **_DEFAULT_ADMIN_PROPERTIES,
        **{k: v for k, v in base_without_client_id.items() if k not in _CONSUMER_ONLY_PROPERTIES},
    }
    admin_properties["client.id"] = f"{client_id}-watermarks"
    return consumer_properties, admin_properties


def load_settings(env: Mapping[str, str]) -> Settings:
    """Parse and validate every setting; raises `ConfigError` on the first problem."""
    cluster_name = _require(env, "CLUSTER_NAME")
    monitoring_group_id = env.get("MONITORING_GROUP_ID", f"kafka-lag-age-exporter-{cluster_name}")
    if not monitoring_group_id.strip():
        raise ConfigError("MONITORING_GROUP_ID must not be empty")

    interval, catchup_timeout, deadline, request_timeout_ms = _load_timing(env)
    batch_size = _parse_int(env, "WATERMARK_BATCH_SIZE", 5000)
    batches_in_flight = _parse_int(env, "MAX_WATERMARK_BATCHES_IN_FLIGHT", 8)
    max_pair_skew, allow_skew_override = _load_pair_skew(env, interval)
    fail_closed, snapshot_grace = _load_failure_mode(env)
    max_group_partitions = _parse_int(env, "MAX_GROUP_PARTITIONS", 50000)
    state_gc_cycles = _parse_int(env, "STATE_GC_CYCLES", 20)
    fine_history, coarse_step, max_history = _load_lag_age_history(env, interval)
    group_allowlist, group_denylist, topic_allowlist, topic_denylist = _load_filters(env)
    diagnostic_metrics_enabled = _parse_bool(env, "DIAGNOSTIC_METRICS_ENABLED", False)
    metrics_host = _require(env, "METRICS_HOST")
    metrics_port = _parse_int(env, "METRICS_PORT", 9443)
    metrics_tls_cert_file = _check_readable_file(env, "METRICS_TLS_CERT_FILE")
    metrics_tls_key_file = _check_readable_file(env, "METRICS_TLS_KEY_FILE")
    metrics_client_ca_file = _check_readable_file(env, "METRICS_CLIENT_CA_FILE")
    metrics_tls_reload_interval = _parse_float(env, "METRICS_TLS_RELOAD_INTERVAL_SECONDS", 60)
    probe_host = _require(env, "PROBE_HOST")
    probe_port = _parse_int(env, "PROBE_PORT", 8080)
    if (metrics_host, metrics_port) == (probe_host, probe_port):
        raise ConfigError(
            "METRICS_HOST and METRICS_PORT must not equal PROBE_HOST and PROBE_PORT: "
            "the metrics and probe listeners need different addresses"
        )
    log_level = env.get("LOG_LEVEL", "INFO").strip().upper()
    if log_level not in _LOG_LEVELS:
        raise ConfigError(f"LOG_LEVEL must be one of {', '.join(_LOG_LEVELS)}")

    return Settings(
        cluster_name=cluster_name,
        monitoring_group_id=monitoring_group_id,
        collection_interval_seconds=interval,
        offsets_catchup_timeout_seconds=catchup_timeout,
        watermark_request_timeout_ms=request_timeout_ms,
        watermark_collection_deadline_seconds=deadline,
        watermark_batch_size=batch_size,
        max_watermark_batches_in_flight=batches_in_flight,
        max_pair_skew_seconds=max_pair_skew,
        allow_pair_skew_below_recommended=allow_skew_override,
        fail_closed=fail_closed,
        snapshot_grace_seconds=snapshot_grace,
        lag_age_fine_history_seconds=fine_history,
        lag_age_coarse_step_seconds=coarse_step,
        lag_age_max_history_seconds=max_history,
        max_group_partitions=max_group_partitions,
        state_gc_cycles=state_gc_cycles,
        group_allowlist=group_allowlist,
        group_denylist=group_denylist,
        topic_allowlist=topic_allowlist,
        topic_denylist=topic_denylist,
        diagnostic_metrics_enabled=diagnostic_metrics_enabled,
        metrics_host=metrics_host,
        metrics_port=metrics_port,
        metrics_tls_cert_file=metrics_tls_cert_file,
        metrics_tls_key_file=metrics_tls_key_file,
        metrics_client_ca_file=metrics_client_ca_file,
        metrics_tls_reload_interval_seconds=metrics_tls_reload_interval,
        probe_host=probe_host,
        probe_port=probe_port,
        log_level=log_level,
    )
