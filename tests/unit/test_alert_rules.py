"""The shipped Prometheus alert rules: every rule is complete, queries only metric names the
exporter defines, and keeps its thresholds well above one collection interval."""

from __future__ import annotations

import re
from pathlib import Path

from kafka_lag_age_exporter import config, metrics

_RULES = Path(__file__).resolve().parents[2] / "deploy" / "prometheus" / "rules.yml"
_METRIC = re.compile(r"\bkafka_lag_age_[a-z_]+")
_ALERT = re.compile(r"^ {6}- alert: (\S+)\s*$", re.MULTILINE)
# The largest COLLECTION_INTERVAL_SECONDS allowed, and the default MAX_PAIR_SKEW_SECONDS there.
_MAX_INTERVAL = config._RANGES["COLLECTION_INTERVAL_SECONDS"][1]
_MAX_DEFAULT_PAIR_SKEW = config._load_pair_skew({}, _MAX_INTERVAL)[0]
_OUTAGE_SUPPRESSION = (
    'unless on (instance) (kafka_lag_age_exporter_last_collection_outcome{outcome="failure"} == 1'
    " or kafka_lag_age_exporter_business_metrics_available == 0)"
)


def _rules() -> dict[str, str]:
    """Each rule's text, keyed by alert name."""
    text = _RULES.read_text(encoding="utf-8")
    starts = list(_ALERT.finditer(text))
    ends = [match.start() for match in starts[1:]] + [len(text)]
    pairs = zip(starts, ends, strict=True)
    return {match.group(1): text[match.start() : end] for match, end in pairs}


def _field(rule: str, key: str) -> str:
    match = re.search(rf"^ +{key}: (.+?)\s*$", rule, re.MULTILINE)
    assert match, f"missing {key}"
    return match.group(1)


def _exported_metric_names() -> set[str]:
    """Every family name metrics.py can emit: its `f"{namespace}_name"` literals plus the
    health series it names through `_HELP`."""
    source = Path(metrics.__file__).read_text(encoding="utf-8")
    prefixes = {"_NAMESPACE": metrics._NAMESPACE, "_EXPORTER_NS": metrics._EXPORTER_NS}
    literals = re.findall(r'f"\{(_NAMESPACE|_EXPORTER_NS)\}_([a-z_]+)"', source)
    names = {f"{prefixes[prefix]}_{suffix}" for prefix, suffix in literals}
    return names | {f"{metrics._EXPORTER_NS}_{name}" for name in metrics._HELP}


def _threshold(expr: str, metric: str) -> float:
    match = re.search(rf"{metric}\b.*?>\s*([0-9.]+)\s*$", expr)
    assert match, f"no '> threshold' on {metric}"
    return float(match.group(1))


def test_rules_file_declares_one_group() -> None:
    text = _RULES.read_text(encoding="utf-8")
    assert re.search(r"^groups:\s*$", text, re.MULTILINE)
    assert re.findall(r"^ {2}- name: (\S+)\s*$", text, re.MULTILINE) == ["kafka-lag-age"]
    assert len(_rules()) == len(re.findall(r"^\s*- alert:", text, re.MULTILINE))


def test_every_rule_has_expr_for_severity_summary_and_description() -> None:
    rules = _rules()
    assert rules
    for name, rule in rules.items():
        assert re.fullmatch(r"KafkaLagAge[A-Za-z]+", name), name
        assert _field(rule, "expr"), name
        assert re.fullmatch(r"\d+[smh]", _field(rule, "for")), name
        assert _field(rule, "severity") in ("warning", "critical"), name
        assert _field(rule, "summary").strip('"'), name
        assert _field(rule, "description").strip('"'), name


def test_rules_query_only_exported_metrics() -> None:
    known = _exported_metric_names()
    used = {name for rule in _rules().values() for name in _METRIC.findall(_field(rule, "expr"))}
    assert used, "no exporter metric used"
    assert used <= known, sorted(used - known)


def test_view_behind_alert_is_far_above_the_pair_skew_never_above_zero() -> None:
    metric = "kafka_lag_age_exporter_offsets_topic_max_view_behind_seconds"
    exprs = [_field(rule, "expr") for rule in _rules().values() if metric in rule]
    assert exprs
    for expr in exprs:
        assert _threshold(expr, metric) >= 2 * _MAX_DEFAULT_PAIR_SKEW, expr


def test_lag_age_alert_is_per_topic_and_well_above_the_interval() -> None:
    exprs = [
        _field(rule, "expr")
        for rule in _rules().values()
        if "kafka_lag_age_seconds" in _field(rule, "expr")
    ]
    assert exprs
    for expr in exprs:
        assert "max by (cluster, consumer_group, topic) (kafka_lag_age_seconds)" in expr, expr
        assert _threshold(expr, "kafka_lag_age_seconds") >= 10 * _MAX_INTERVAL, expr


def test_missing_values_are_alerted_on_through_the_state_series() -> None:
    exprs = [_field(rule, "expr") for rule in _rules().values()]
    assert any('kafka_lag_age_state{state!="ok"}' in expr for expr in exprs)


def test_keys_not_ok_is_suppressed_per_exporter_during_an_outage() -> None:
    expr = _field(_rules()["KafkaLagAgeKeysNotOk"], "expr")
    assert expr.startswith("count by (cluster, instance, consumer_group, topic) ("), expr
    assert f'kafka_lag_age_state{{state!="ok"}} {_OUTAGE_SUPPRESSION}' in expr, expr
