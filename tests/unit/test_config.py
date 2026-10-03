"""Unit tests for `config.py` settings loading."""

from __future__ import annotations

import logging
from pathlib import Path

import pytest
from confluent_kafka.admin import AdminClient

from backlog_drain_exporter import config
from backlog_drain_exporter.config import ConfigError, build_kafka_client_properties, load_settings


@pytest.fixture
def cert_files(tmp_path: Path) -> dict[str, str]:
    files = {}
    for name in ("cert.pem", "key.pem", "ca.pem"):
        path = tmp_path / name
        path.write_text("placeholder")
        files[name] = str(path)
    return files


@pytest.fixture
def base_env(cert_files: dict[str, str]) -> dict[str, str]:
    return {
        "CLUSTER_NAME": "prod-east",
        "METRICS_HOST": "metrics.internal",
        "METRICS_TLS_CERT_FILE": cert_files["cert.pem"],
        "METRICS_TLS_KEY_FILE": cert_files["key.pem"],
        "METRICS_CLIENT_CA_FILE": cert_files["ca.pem"],
        "PROBE_HOST": "probes.internal",
    }


def test_defaults(base_env: dict[str, str]) -> None:
    settings = load_settings(base_env)
    assert settings.cluster_name == "prod-east"
    assert settings.monitoring_group_id == "backlog-drain-exporter-prod-east"
    assert settings.collection_interval_seconds == 15
    assert settings.offsets_catchup_timeout_seconds == 3
    assert settings.watermark_collection_deadline_seconds == 7.5
    assert settings.watermark_request_timeout_ms == 3000
    assert settings.watermark_batch_size == 5000
    assert settings.max_watermark_batches_in_flight == 8
    assert settings.max_pair_skew_seconds == 30
    assert settings.allow_pair_skew_below_recommended is False
    assert settings.fail_closed is True
    assert settings.snapshot_grace_seconds == 0
    assert settings.max_drain_time_seconds == 2592000
    assert settings.max_group_partitions == 50000
    assert settings.state_gc_cycles == 20
    assert settings.group_allowlist == ()
    assert settings.group_denylist == ()
    assert settings.topic_allowlist == ()
    assert settings.topic_denylist == ()
    assert settings.diagnostic_metrics_enabled is False
    assert settings.metrics_port == 9443
    assert settings.metrics_tls_reload_interval_seconds == 60
    assert settings.probe_port == 8080
    assert settings.log_level == "INFO"


def test_monitoring_group_id_override(base_env: dict[str, str]) -> None:
    base_env["MONITORING_GROUP_ID"] = "my-monitor"
    assert load_settings(base_env).monitoring_group_id == "my-monitor"


def test_cluster_name_required(base_env: dict[str, str]) -> None:
    del base_env["CLUSTER_NAME"]
    with pytest.raises(ConfigError, match="CLUSTER_NAME"):
        load_settings(base_env)


@pytest.mark.parametrize("value", ["4", "61"])
def test_collection_interval_out_of_range(base_env: dict[str, str], value: str) -> None:
    base_env["COLLECTION_INTERVAL_SECONDS"] = value
    with pytest.raises(ConfigError, match="COLLECTION_INTERVAL_SECONDS"):
        load_settings(base_env)


@pytest.mark.parametrize("value", ["5", "60"])
def test_collection_interval_boundaries_ok(base_env: dict[str, str], value: str) -> None:
    # Explicit timing that fits the cycle budget rule at both extremes, since the
    # interval-scaled defaults only satisfy it for COLLECTION_INTERVAL_SECONDS >= 13.
    base_env["COLLECTION_INTERVAL_SECONDS"] = value
    base_env["OFFSETS_CATCHUP_TIMEOUT_SECONDS"] = "1"
    base_env["WATERMARK_COLLECTION_DEADLINE_SECONDS"] = "0.2"
    base_env["WATERMARK_REQUEST_TIMEOUT_MS"] = "100"
    assert load_settings(base_env).collection_interval_seconds == float(value)


def test_offsets_catchup_timeout_out_of_range(base_env: dict[str, str]) -> None:
    base_env["COLLECTION_INTERVAL_SECONDS"] = "30"
    base_env["OFFSETS_CATCHUP_TIMEOUT_SECONDS"] = "11"  # > 30 / 3
    with pytest.raises(ConfigError, match="OFFSETS_CATCHUP_TIMEOUT_SECONDS"):
        load_settings(base_env)


def test_offsets_catchup_timeout_below_one(base_env: dict[str, str]) -> None:
    base_env["OFFSETS_CATCHUP_TIMEOUT_SECONDS"] = "0.5"
    with pytest.raises(ConfigError, match="OFFSETS_CATCHUP_TIMEOUT_SECONDS"):
        load_settings(base_env)


def test_watermark_request_timeout_default_scales_with_interval(
    base_env: dict[str, str],
) -> None:
    base_env["COLLECTION_INTERVAL_SECONDS"] = "20"
    settings = load_settings(base_env)
    assert settings.watermark_collection_deadline_seconds == 10.0


def test_watermark_request_timeout_must_be_below_deadline(base_env: dict[str, str]) -> None:
    base_env["WATERMARK_COLLECTION_DEADLINE_SECONDS"] = "2"
    base_env["WATERMARK_REQUEST_TIMEOUT_MS"] = "2000"
    with pytest.raises(ConfigError, match="WATERMARK_REQUEST_TIMEOUT_MS"):
        load_settings(base_env)


def test_default_timeout_budget_rejected_below_13s_interval(base_env: dict[str, str]) -> None:
    base_env["COLLECTION_INTERVAL_SECONDS"] = "12"
    with pytest.raises(ConfigError) as exc_info:
        load_settings(base_env)
    message = str(exc_info.value)
    assert "OFFSETS_CATCHUP_TIMEOUT_SECONDS" in message
    assert "WATERMARK_COLLECTION_DEADLINE_SECONDS" in message
    assert "WATERMARK_REQUEST_TIMEOUT_MS" in message
    assert "COLLECTION_INTERVAL_SECONDS" in message


def test_default_timeout_budget_accepted_at_13s_interval(base_env: dict[str, str]) -> None:
    base_env["COLLECTION_INTERVAL_SECONDS"] = "13"
    load_settings(base_env)  # must not raise


@pytest.mark.parametrize("value", ["99", "50001"])
def test_watermark_batch_size_out_of_range(base_env: dict[str, str], value: str) -> None:
    base_env["WATERMARK_BATCH_SIZE"] = value
    with pytest.raises(ConfigError, match="WATERMARK_BATCH_SIZE"):
        load_settings(base_env)


@pytest.mark.parametrize("value", ["0", "33"])
def test_max_watermark_batches_in_flight_out_of_range(base_env: dict[str, str], value: str) -> None:
    base_env["MAX_WATERMARK_BATCHES_IN_FLIGHT"] = value
    with pytest.raises(ConfigError, match="MAX_WATERMARK_BATCHES_IN_FLIGHT"):
        load_settings(base_env)


def test_max_pair_skew_default_scales_with_interval(base_env: dict[str, str]) -> None:
    base_env["COLLECTION_INTERVAL_SECONDS"] = "40"
    assert load_settings(base_env).max_pair_skew_seconds == 80


def test_max_pair_skew_below_recommended_rejected(base_env: dict[str, str]) -> None:
    base_env["MAX_PAIR_SKEW_SECONDS"] = "10"
    with pytest.raises(ConfigError, match="MAX_PAIR_SKEW_SECONDS"):
        load_settings(base_env)


def test_max_pair_skew_below_recommended_allowed_with_override(
    base_env: dict[str, str],
) -> None:
    base_env["MAX_PAIR_SKEW_SECONDS"] = "10"
    base_env["ALLOW_PAIR_SKEW_BELOW_RECOMMENDED"] = "true"
    settings = load_settings(base_env)
    assert settings.max_pair_skew_seconds == 10
    assert settings.allow_pair_skew_below_recommended is True


def test_snapshot_grace_required_when_not_fail_closed(base_env: dict[str, str]) -> None:
    base_env["FAIL_CLOSED"] = "false"
    with pytest.raises(ConfigError, match="SNAPSHOT_GRACE_SECONDS"):
        load_settings(base_env)


def test_snapshot_grace_positive_when_not_fail_closed_ok(base_env: dict[str, str]) -> None:
    base_env["FAIL_CLOSED"] = "false"
    base_env["SNAPSHOT_GRACE_SECONDS"] = "5"
    settings = load_settings(base_env)
    assert settings.fail_closed is False
    assert settings.snapshot_grace_seconds == 5


def test_snapshot_grace_zero_ok_when_fail_closed(base_env: dict[str, str]) -> None:
    settings = load_settings(base_env)
    assert settings.snapshot_grace_seconds == 0


def test_max_drain_time_must_be_positive(base_env: dict[str, str]) -> None:
    base_env["MAX_DRAIN_TIME_SECONDS"] = "0"
    with pytest.raises(ConfigError, match="MAX_DRAIN_TIME_SECONDS"):
        load_settings(base_env)


def test_max_group_partitions_must_be_positive(base_env: dict[str, str]) -> None:
    base_env["MAX_GROUP_PARTITIONS"] = "0"
    with pytest.raises(ConfigError, match="MAX_GROUP_PARTITIONS"):
        load_settings(base_env)


def test_state_gc_cycles_minimum(base_env: dict[str, str]) -> None:
    base_env["STATE_GC_CYCLES"] = "1"
    with pytest.raises(ConfigError, match="STATE_GC_CYCLES"):
        load_settings(base_env)


def test_allow_deny_lists_compile(base_env: dict[str, str]) -> None:
    base_env["GROUP_ALLOWLIST"] = "team-a-.*, team-b-.*"
    base_env["GROUP_DENYLIST"] = "team-a-test"
    base_env["TOPIC_ALLOWLIST"] = "orders"
    base_env["TOPIC_DENYLIST"] = ""
    settings = load_settings(base_env)
    assert [p.pattern for p in settings.group_allowlist] == ["team-a-.*", "team-b-.*"]
    assert [p.pattern for p in settings.group_denylist] == ["team-a-test"]
    assert [p.pattern for p in settings.topic_allowlist] == ["orders"]
    assert settings.topic_denylist == ()


@pytest.mark.parametrize(
    "key", ["GROUP_ALLOWLIST", "GROUP_DENYLIST", "TOPIC_ALLOWLIST", "TOPIC_DENYLIST"]
)
def test_invalid_regex_is_config_error(base_env: dict[str, str], key: str) -> None:
    base_env[key] = "team-[a-"
    with pytest.raises(ConfigError, match=key):
        load_settings(base_env)


def test_diagnostic_metrics_enabled_parsed(base_env: dict[str, str]) -> None:
    base_env["DIAGNOSTIC_METRICS_ENABLED"] = "true"
    assert load_settings(base_env).diagnostic_metrics_enabled is True


def test_metrics_host_required(base_env: dict[str, str]) -> None:
    del base_env["METRICS_HOST"]
    with pytest.raises(ConfigError, match="METRICS_HOST"):
        load_settings(base_env)


def test_metrics_port_override(base_env: dict[str, str]) -> None:
    base_env["METRICS_PORT"] = "8443"
    assert load_settings(base_env).metrics_port == 8443


@pytest.mark.parametrize(
    "key", ["METRICS_TLS_CERT_FILE", "METRICS_TLS_KEY_FILE", "METRICS_CLIENT_CA_FILE"]
)
def test_metrics_tls_files_required(base_env: dict[str, str], key: str) -> None:
    del base_env[key]
    with pytest.raises(ConfigError, match=key):
        load_settings(base_env)


def test_metrics_tls_file_must_exist(base_env: dict[str, str], tmp_path: Path) -> None:
    base_env["METRICS_TLS_CERT_FILE"] = str(tmp_path / "missing.pem")
    with pytest.raises(ConfigError, match="METRICS_TLS_CERT_FILE"):
        load_settings(base_env)


def test_metrics_tls_reload_interval_override(base_env: dict[str, str]) -> None:
    base_env["METRICS_TLS_RELOAD_INTERVAL_SECONDS"] = "30"
    assert load_settings(base_env).metrics_tls_reload_interval_seconds == 30


def test_probe_host_required(base_env: dict[str, str]) -> None:
    del base_env["PROBE_HOST"]
    with pytest.raises(ConfigError, match="PROBE_HOST"):
        load_settings(base_env)


def test_probe_port_override(base_env: dict[str, str]) -> None:
    base_env["PROBE_PORT"] = "8081"
    assert load_settings(base_env).probe_port == 8081


def test_log_level_default(base_env: dict[str, str]) -> None:
    assert load_settings(base_env).log_level == "INFO"


def test_log_level_case_insensitive(base_env: dict[str, str]) -> None:
    base_env["LOG_LEVEL"] = "debug"
    assert load_settings(base_env).log_level == "DEBUG"


def test_log_level_passed_through_unvalidated(base_env: dict[str, str]) -> None:
    # LOG_LEVEL is passed through to logging rather than checked against an enum.
    base_env["LOG_LEVEL"] = "VERBOSE"
    assert load_settings(base_env).log_level == "VERBOSE"


def test_invalid_boolean_value(base_env: dict[str, str]) -> None:
    base_env["FAIL_CLOSED"] = "maybe"
    with pytest.raises(ConfigError, match="FAIL_CLOSED"):
        load_settings(base_env)


def test_invalid_integer_value(base_env: dict[str, str]) -> None:
    base_env["WATERMARK_BATCH_SIZE"] = "not-a-number"
    with pytest.raises(ConfigError, match="WATERMARK_BATCH_SIZE"):
        load_settings(base_env)


def test_invalid_float_value(base_env: dict[str, str]) -> None:
    base_env["COLLECTION_INTERVAL_SECONDS"] = "not-a-number"
    with pytest.raises(ConfigError, match="COLLECTION_INTERVAL_SECONDS"):
        load_settings(base_env)


# --- Kafka client properties ---


def test_bootstrap_servers_required() -> None:
    with pytest.raises(ConfigError, match=r"bootstrap\.servers"):
        build_kafka_client_properties({}, "monitor-group")


def test_env_pass_through_and_properties_file_env_excluded(tmp_path: Path) -> None:
    empty_props_file = tmp_path / "empty.properties"
    empty_props_file.write_text("")
    env = {
        "KAFKA_BOOTSTRAP_SERVERS": "broker1:9092,broker2:9092",
        "KAFKA_SASL_OAUTHBEARER_CLIENT_ID": "abc",
        "KAFKA_PROPERTIES_FILE": str(empty_props_file),
    }
    consumer, admin = build_kafka_client_properties(env, "monitor-group")
    assert consumer["bootstrap.servers"] == "broker1:9092,broker2:9092"
    assert consumer["sasl.oauthbearer.client.id"] == "abc"
    assert admin["bootstrap.servers"] == "broker1:9092,broker2:9092"
    assert admin["sasl.oauthbearer.client.id"] == "abc"
    assert "properties.file" not in consumer
    assert "properties.file" not in admin


def test_properties_file_parsed_and_overridden_by_env(tmp_path: Path) -> None:
    props_file = tmp_path / "kafka.properties"
    props_file.write_text(
        "# a comment\n\nbootstrap.servers=from-file:9092\nsecurity.protocol=PLAINTEXT\n"
    )
    env = {
        "KAFKA_PROPERTIES_FILE": str(props_file),
        "KAFKA_BOOTSTRAP_SERVERS": "from-env:9092",
    }
    consumer, _ = build_kafka_client_properties(env, "monitor-group")
    assert consumer["bootstrap.servers"] == "from-env:9092"
    assert consumer["security.protocol"] == "PLAINTEXT"


def test_properties_file_missing_is_config_error(tmp_path: Path) -> None:
    env = {
        "KAFKA_PROPERTIES_FILE": str(tmp_path / "missing.properties"),
        "KAFKA_BOOTSTRAP_SERVERS": "broker:9092",
    }
    with pytest.raises(ConfigError, match="KAFKA_PROPERTIES_FILE"):
        build_kafka_client_properties(env, "monitor-group")


def test_properties_file_malformed_line_is_config_error_without_echoing_line(
    tmp_path: Path,
) -> None:
    props_file = tmp_path / "kafka.properties"
    props_file.write_text("bootstrap.servers=from-file:9092\nsasl.jaas.config-hunter2\n")
    env = {
        "KAFKA_PROPERTIES_FILE": str(props_file),
        "KAFKA_BOOTSTRAP_SERVERS": "broker:9092",
    }
    with pytest.raises(ConfigError) as exc_info:
        build_kafka_client_properties(env, "monitor-group")
    message = str(exc_info.value)
    assert "line 2" in message
    assert "hunter2" not in message


def test_client_id_default_and_suffixes() -> None:
    env = {"KAFKA_BOOTSTRAP_SERVERS": "broker:9092"}
    consumer, admin = build_kafka_client_properties(env, "monitor-group")
    assert consumer["client.id"] == "backlog-drain-exporter-offsets"
    assert admin["client.id"] == "backlog-drain-exporter-watermarks"


def test_client_id_user_base_is_not_a_config_error() -> None:
    env = {"KAFKA_BOOTSTRAP_SERVERS": "broker:9092", "KAFKA_CLIENT_ID": "my-app"}
    consumer, admin = build_kafka_client_properties(env, "monitor-group")
    assert consumer["client.id"] == "my-app-offsets"
    assert admin["client.id"] == "my-app-watermarks"


@pytest.mark.parametrize(
    "key,value",
    [
        ("KAFKA_ENABLE_AUTO_COMMIT", "false"),
        ("KAFKA_ENABLE_AUTO_OFFSET_STORE", "false"),
        ("KAFKA_ISOLATION_LEVEL", "read_committed"),
        ("KAFKA_AUTO_OFFSET_RESET", "earliest"),
        ("KAFKA_ENABLE_PARTITION_EOF", "true"),
        ("KAFKA_GROUP_ID", "monitor-group"),
    ],
)
def test_forced_property_override_is_config_error_even_when_matching(key: str, value: str) -> None:
    env = {"KAFKA_BOOTSTRAP_SERVERS": "broker:9092", key: value}
    with pytest.raises(ConfigError):
        build_kafka_client_properties(env, "monitor-group")


def test_consumer_gets_forced_overrides_and_group_id() -> None:
    env = {"KAFKA_BOOTSTRAP_SERVERS": "broker:9092"}
    consumer, _ = build_kafka_client_properties(env, "monitor-group")
    assert consumer["enable.auto.commit"] == "false"
    assert consumer["enable.auto.offset.store"] == "false"
    assert consumer["isolation.level"] == "read_committed"
    assert consumer["auto.offset.reset"] == "earliest"
    assert consumer["enable.partition.eof"] == "true"
    assert consumer["group.id"] == "monitor-group"


def test_admin_defaults_to_a_short_metadata_max_age() -> None:
    """A leader move otherwise leaves list_offsets failing with FENCED_LEADER_EPOCH until
    librdkafka's metadata cache expires (up to 15 min by default)."""
    env = {"KAFKA_BOOTSTRAP_SERVERS": "broker:9092"}
    consumer, admin = build_kafka_client_properties(env, "monitor-group")
    assert admin["metadata.max.age.ms"] == "30000"
    assert "metadata.max.age.ms" not in consumer


def test_admin_metadata_max_age_is_user_overridable() -> None:
    env = {"KAFKA_BOOTSTRAP_SERVERS": "broker:9092", "KAFKA_METADATA_MAX_AGE_MS": "60000"}
    consumer, admin = build_kafka_client_properties(env, "monitor-group")
    assert admin["metadata.max.age.ms"] == "60000"
    assert consumer["metadata.max.age.ms"] == "60000"  # user pass-through applies to both


def test_admin_excludes_consumer_only_properties() -> None:
    env = {"KAFKA_BOOTSTRAP_SERVERS": "broker:9092"}
    _, admin = build_kafka_client_properties(env, "monitor-group")
    for key in (
        "enable.auto.commit",
        "enable.auto.offset.store",
        "isolation.level",
        "auto.offset.reset",
        "enable.partition.eof",
        "group.id",
    ):
        assert key not in admin


def test_admin_excludes_user_supplied_consumer_only_properties() -> None:
    """Consumer-only pass-through settings reach the consumer, never the AdminClient."""
    env = {
        "KAFKA_BOOTSTRAP_SERVERS": "broker:9092",
        "KAFKA_FETCH_WAIT_MAX_MS": "200",
        "KAFKA_SESSION_TIMEOUT_MS": "30000",
        "KAFKA_SOCKET_TIMEOUT_MS": "20000",
    }
    consumer, admin = build_kafka_client_properties(env, "monitor-group")

    assert consumer["fetch.wait.max.ms"] == "200"
    assert consumer["session.timeout.ms"] == "30000"
    assert "fetch.wait.max.ms" not in admin
    assert "session.timeout.ms" not in admin
    assert admin["socket.timeout.ms"] == "20000"  # a shared property still reaches both


def test_the_consumer_only_list_matches_the_pinned_librdkafka() -> None:
    """Every listed name must be one librdkafka itself ignores on an admin (producer) handle,
    so the list is re-proven whenever the client pin changes. No broker is configured,
    so nothing connects; one property per client, since an alias's warning names its target."""
    messages: list[str] = []

    class _Capture(logging.Handler):
        def emit(self, record: logging.LogRecord) -> None:
            messages.append(record.getMessage())

    logger = logging.getLogger("test_config.consumer_only")
    logger.addHandler(_Capture())
    logger.setLevel(logging.WARNING)
    try:
        for name in sorted(config._CONSUMER_ONLY_PROPERTIES):
            messages.clear()
            admin = AdminClient({name: _SAMPLE_VALUES.get(name, "1000")}, logger=logger)
            admin.poll(0.3)
            assert any("is a consumer property" in m for m in messages), name
    finally:
        logger.handlers.clear()


_SAMPLE_VALUES = {
    "group.id": "g",
    "group.instance.id": "i",
    "partition.assignment.strategy": "range",
    "group.protocol.type": "consumer",
    "group.protocol": "classic",
    "group.remote.assignor": "uniform",
    "enable.auto.commit": "false",
    "enable.auto.offset.store": "false",
    "offset.store.method": "broker",
    "isolation.level": "read_committed",
    "enable.partition.eof": "true",
    "check.crcs": "true",
    "auto.offset.reset": "earliest",
    "auto.commit.enable": "false",
    "share.acknowledgement.mode": "implicit",
}


def test_gssapi_rejected() -> None:
    env = {
        "KAFKA_BOOTSTRAP_SERVERS": "broker:9092",
        "KAFKA_SASL_MECHANISM": "GSSAPI",
    }
    with pytest.raises(ConfigError, match="GSSAPI"):
        build_kafka_client_properties(env, "monitor-group")


@pytest.mark.parametrize("value", ["GSSAPI", "gssapi"])
def test_gssapi_rejected_under_librdkafkas_canonical_spelling(value: str) -> None:
    """`sasl.mechanisms` is librdkafka's canonical name; `sasl.mechanism` is its alias."""
    env = {"KAFKA_BOOTSTRAP_SERVERS": "broker:9092", "KAFKA_SASL_MECHANISMS": value}
    with pytest.raises(ConfigError, match=r"^sasl\.mechanisms=GSSAPI is not supported$"):
        build_kafka_client_properties(env, "monitor-group")


@pytest.mark.parametrize("value", [" GSSAPI ", "PLAIN "])
def test_a_padded_mechanism_is_rejected_rather_than_passed_on(value: str) -> None:
    """librdkafka receives the raw value, so padding is an error, not silently validated."""
    env = {"KAFKA_BOOTSTRAP_SERVERS": "broker:9092", "KAFKA_SASL_MECHANISM": value}
    with pytest.raises(ConfigError, match=r"^sasl\.mechanism has leading or trailing whitespace$"):
        build_kafka_client_properties(env, "monitor-group")


def test_a_padded_security_protocol_is_rejected() -> None:
    """Otherwise ` SASL_SSL` would skip the check that a SASL protocol names a mechanism."""
    env = {"KAFKA_BOOTSTRAP_SERVERS": "broker:9092", "KAFKA_SECURITY_PROTOCOL": " SASL_SSL"}
    with pytest.raises(
        ConfigError, match=r"^security\.protocol has leading or trailing whitespace$"
    ):
        build_kafka_client_properties(env, "monitor-group")


def test_whitespace_only_credentials_count_as_missing() -> None:
    env = {
        "KAFKA_BOOTSTRAP_SERVERS": "broker:9092",
        "KAFKA_SECURITY_PROTOCOL": "SASL_SSL",
        "KAFKA_SASL_MECHANISM": "PLAIN",
        "KAFKA_SASL_USERNAME": "  ",
        "KAFKA_SASL_PASSWORD": "secret",
    }
    with pytest.raises(ConfigError, match=r"sasl\.username"):
        build_kafka_client_properties(env, "monitor-group")


def test_the_auto_commit_alias_cannot_override_the_forced_setting() -> None:
    """`auto.commit.enable` is librdkafka's alias of the forced `enable.auto.commit`."""
    env = {"KAFKA_BOOTSTRAP_SERVERS": "broker:9092", "KAFKA_AUTO_COMMIT_ENABLE": "true"}
    with pytest.raises(ConfigError, match=r"auto\.commit\.enable is a forced property"):
        build_kafka_client_properties(env, "monitor-group")


def test_the_canonical_mechanism_spelling_is_validated_like_the_alias() -> None:
    env = {
        "KAFKA_BOOTSTRAP_SERVERS": "broker:9092",
        "KAFKA_SECURITY_PROTOCOL": "SASL_SSL",
        "KAFKA_SASL_MECHANISMS": "PLAIN",
    }
    with pytest.raises(ConfigError, match=r"sasl\.username"):
        build_kafka_client_properties(env, "monitor-group")

    env |= {"KAFKA_SASL_USERNAME": "alice", "KAFKA_SASL_PASSWORD": "secret"}
    consumer, admin = build_kafka_client_properties(env, "monitor-group")
    assert consumer["sasl.mechanisms"] == admin["sasl.mechanisms"] == "PLAIN"


def test_sasl_protocol_requires_mechanism() -> None:
    env = {
        "KAFKA_BOOTSTRAP_SERVERS": "broker:9092",
        "KAFKA_SECURITY_PROTOCOL": "SASL_SSL",
    }
    with pytest.raises(ConfigError, match=r"sasl\.mechanism"):
        build_kafka_client_properties(env, "monitor-group")


@pytest.mark.parametrize("mechanism", ["PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512"])
def test_plain_scram_requires_username_and_password(mechanism: str) -> None:
    env = {
        "KAFKA_BOOTSTRAP_SERVERS": "broker:9092",
        "KAFKA_SECURITY_PROTOCOL": "SASL_SSL",
        "KAFKA_SASL_MECHANISM": mechanism,
    }
    with pytest.raises(ConfigError, match=r"sasl\.username"):
        build_kafka_client_properties(env, "monitor-group")

    env["KAFKA_SASL_USERNAME"] = "alice"
    with pytest.raises(ConfigError, match=r"sasl\.password"):
        build_kafka_client_properties(env, "monitor-group")

    env["KAFKA_SASL_PASSWORD"] = "secret"
    consumer, _ = build_kafka_client_properties(env, "monitor-group")
    assert consumer["sasl.username"] == "alice"
