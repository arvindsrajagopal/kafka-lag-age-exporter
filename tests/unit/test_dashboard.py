"""The shipped Grafana dashboard: the committed JSON matches its generator, queries
use only metric names the exporter defines, and health panels take the worst of several shards."""

from __future__ import annotations

import importlib.util
import json
import math
import re
from pathlib import Path
from types import ModuleType
from typing import Any

from backlog_drain_exporter import metrics

_ROOT = Path(__file__).resolve().parents[2]
_GRAFANA = _ROOT / "deploy" / "grafana"
_METRIC = re.compile(r"\bkafka_backlog_drain_[a-z_]+")
_HISTOGRAM_SUFFIXES = ("_bucket", "_sum", "_count")


def _generator() -> ModuleType:
    spec = importlib.util.spec_from_file_location("gen_dashboard", _GRAFANA / "gen_dashboard.py")
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)  # builds the dashboard in memory; writes only as __main__
    return module


def _queries(node: Any) -> list[str]:
    """Every PromQL query in the dashboard: panel targets and template-variable queries."""
    found: list[str] = []
    if isinstance(node, dict):
        for key, value in node.items():
            if key in ("expr", "definition") and isinstance(value, str):
                found.append(value)
            else:
                found.extend(_queries(value))
    elif isinstance(node, list):
        for item in node:
            found.extend(_queries(item))
    return found


def _committed_text() -> str:
    return (_GRAFANA / "backlog-drain.json").read_text(encoding="utf-8")


def _committed() -> dict[str, Any]:
    return json.loads(_committed_text())


def _exported_metric_names() -> set[str]:
    """Every family name metrics.py can emit: its `f"{namespace}_name"` literals plus the
    health series it names through `_HELP`."""
    source = Path(metrics.__file__).read_text(encoding="utf-8")
    prefixes = {"_NAMESPACE": metrics._NAMESPACE, "_EXPORTER_NS": metrics._EXPORTER_NS}
    literals = re.findall(r'f"\{(_NAMESPACE|_EXPORTER_NS)\}_([a-z_]+)"', source)
    names = {f"{prefixes[prefix]}_{suffix}" for prefix, suffix in literals}
    return names | {f"{metrics._EXPORTER_NS}_{name}" for name in metrics._HELP}


def _base_name(name: str, known: set[str]) -> str:
    for suffix in _HISTOGRAM_SUFFIXES:
        if name.endswith(suffix) and name.removesuffix(suffix) in known:
            return name.removesuffix(suffix)
    return name


def test_committed_dashboard_matches_its_generator() -> None:
    assert _committed_text() == _generator().render(), (
        "run: .venv/bin/python deploy/grafana/gen_dashboard.py"
    )


def test_dashboard_queries_only_exported_metrics() -> None:
    known = _exported_metric_names()
    used = {_base_name(name, known) for q in _queries(_committed()) for name in _METRIC.findall(q)}

    assert used, "the dashboard should query exporter metrics"
    assert used <= known, f"not exported: {sorted(used - known)}"


def test_health_status_panels_take_the_worst_instance() -> None:
    queries = "\n".join(_queries(_committed()))
    for metric in ("ready", "business_metrics_available", "bootstrap_complete"):
        assert f"min(kafka_backlog_drain_exporter_{metric}{{" in queries
        assert f"max(kafka_backlog_drain_exporter_{metric}{{" not in queries


def test_a_down_exporter_counts_as_not_ready() -> None:
    """An exporter whose scrape fails has no series, so min() alone would skip it."""
    ready = next(q for q in _queries(_committed()) if "exporter_ready{" in q and "min(" in q)

    assert "up{" in ready and "== 0" in ready and "last_over_time(" in ready


def _all_panels(panels: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return [p for panel in panels for p in (panel, *_all_panels(panel.get("panels", [])))]


def _top_n_charts() -> list[dict[str, Any]]:
    return [
        p
        for p in _all_panels(_committed()["panels"])
        if p["type"] == "timeseries" and any("topk(" in t["expr"] for t in p["targets"])
    ]


def test_time_series_top_n_is_ranked_once_over_the_whole_range() -> None:
    """A bare topk() in a range query re-ranks at every step, so a series drops out whenever its
    rank shuffles and its line breaks; ranking at `@ end()` over `$__range` keeps one set."""
    ranked = [t["expr"] for p in _top_n_charts() for t in p["targets"]]

    assert len(ranked) == 5
    for expr in ranked:
        drawn, _, ranking = expr.partition(" and on(")
        assert ranking and "topk(" not in drawn, expr
        assert "@ end()" in ranking and "[$__range" in ranking, expr
        assert "topk(20, " in ranking, expr


def test_over_time_charts_share_line_style_legend_and_step() -> None:
    charts = _top_n_charts()

    assert len(charts) == 5  # drain time and lag, per group/topic and per partition; progress rate
    for chart in charts:
        custom = chart["fieldConfig"]["defaults"]["custom"]
        assert (custom["lineWidth"], custom["showPoints"]) == (2, "never"), chart["title"]
        assert chart["options"]["legend"] == {
            "displayMode": "table",
            "placement": "right",
            "calcs": ["lastNotNull"],
            "sortBy": "Last *",
            "sortDesc": True,
        }, chart["title"]
        assert chart["interval"] == "1m", chart["title"]


def test_every_line_chart_shares_the_line_style() -> None:
    """Every time-series panel drawn as lines, including the internals charts (only the bar-drawn
    error chart differs), so a new chart cannot quietly fall back to Grafana's defaults."""
    charts = [p for p in _all_panels(_committed()["panels"]) if p["type"] == "timeseries"]
    lines = [p for p in charts if p["fieldConfig"]["defaults"]["custom"].get("drawStyle") != "bars"]

    assert len(lines) == len(charts) - 1
    for chart in lines:
        custom = chart["fieldConfig"]["defaults"]["custom"]
        assert (custom["lineWidth"], custom["showPoints"]) == (2, "never"), chart["title"]


_DRAIN_METRICS = ("kafka_backlog_drain_time_seconds", "kafka_backlog_drain_topic_time_seconds")


def _drain_panels() -> list[dict[str, Any]]:
    return [
        p
        for p in _all_panels(_committed()["panels"])
        if any(m in t["expr"] for t in p.get("targets", []) for m in _DRAIN_METRICS)
    ]


def _drain_field(panel: dict[str, Any]) -> dict[str, Any]:
    """The drain-time field config: the panel defaults, or the table's "drain time" column."""
    for override in panel["fieldConfig"]["overrides"]:
        if override["matcher"]["options"] == "drain time":
            return {p["id"].removeprefix("custom."): p["value"] for p in override["properties"]}
    defaults: dict[str, Any] = panel["fieldConfig"]["defaults"]
    return defaults


def _value_ranges(field: dict[str, Any]) -> list[tuple[float, float, str, str]]:
    ranges = [m["options"] for m in field["mappings"]]
    return [
        (r["from"], r["to"], r["result"]["text"], r["result"].get("color", ""))
        for r in ranges
        if r["result"]["text"]
    ]


def test_every_drain_time_panel_shows_one_value_rule() -> None:
    """Below a week the real value, a week or more "≥ 1 week" (orange), +Inf "∞ stopped" (red):
    the same query transform, mappings, unit, automatic decimals and wording in all four."""
    generator = _generator()
    week, inf = generator.WEEK, generator.INF_DRAW
    expected = [(week, inf - 1, "≥ 1 week", "orange"), (inf, 1e300, "∞ stopped", "red")]
    panels = _drain_panels()

    assert sorted(p["type"] for p in panels) == ["bargauge", "table", "timeseries", "timeseries"]
    for panel in panels:
        for target in panel["targets"]:
            expr = target["expr"]
            assert "clamp_max(" in expr and f", {week})" in expr, panel["title"]
            assert "== bool +Inf" in expr and str(inf - week) in expr, panel["title"]
            # `==` binds tighter than `and`: the compared operand must be bracketed whole.
            assert expr.count("== bool +Inf") == expr.count(" + (("), panel["title"]
            compared = expr[expr.index(" + ((") : expr.index(") == bool +Inf")]
            if panel["type"] == "timeseries":  # charts transform only the filtered top 20
                assert " and on(" in compared, panel["title"]
        field = _drain_field(panel)
        assert _value_ranges(field) == expected, panel["title"]
        assert field["unit"] == "s" and "decimals" not in field, panel["title"]
        assert generator.VALUE_NOTE in panel["description"], panel["title"]


def test_drain_time_bar_gauge_and_table_share_one_colour_scale() -> None:
    generator = _generator()
    coloured = [p for p in _drain_panels() if p["type"] != "timeseries"]

    assert len(coloured) == 2
    for panel in coloured:
        steps = _drain_field(panel)["thresholds"]["steps"]
        assert [(s["color"], s["value"]) for s in steps] == [
            ("green", None),
            ("yellow", generator.JITTER),
            ("orange", generator.HOUR),
            ("red", generator.INF_DRAW),
        ], panel["title"]


def test_drain_time_charts_share_an_axis_that_fits_the_data_and_ends_at_infinity() -> None:
    """Symlog draws 0 and keeps finite values readable under the ∞ line. Grafana sizes a symlog
    axis from the data up to the next power of ten and ignores soft limits, and a fixed max would
    pin every chart at ∞, so neither may be set; with a whole decade between a week and ∞, a
    week-or-more line tops the axis at a "≥ 1 week" tick, never "∞ stopped", months or years."""
    generator = _generator()
    week, inf = generator.WEEK, generator.INF_DRAW
    charts = [p for p in _drain_panels() if p["type"] == "timeseries"]

    assert len(charts) == 2
    first = charts[0]["fieldConfig"]["defaults"]
    for chart in charts:
        defaults = chart["fieldConfig"]["defaults"]
        custom = defaults["custom"]
        assert custom["scaleDistribution"] == {"type": "symlog", "log": 10, "linearThreshold": 1}
        assert defaults["min"] == 0 and "max" not in defaults, chart["title"]
        assert not {"axisSoftMin", "axisSoftMax"} & custom.keys(), chart["title"]
        assert defaults["mappings"] == first["mappings"], chart["title"]
        assert defaults["thresholds"] == first["thresholds"], chart["title"]
        assert defaults["thresholds"]["steps"][1]["value"] == generator.JITTER, chart["title"]
        assert custom["thresholdsStyle"] == {"mode": "area"}, chart["title"]
    decade = 10 ** math.ceil(math.log10(week))  # the first power of ten above a week
    assert inf == 10 * decade
    assert any(f <= decade <= t and text == "≥ 1 week" for f, t, text, _ in _value_ranges(first))


def test_operator_guide_describes_the_dashboard_as_built() -> None:
    guide = " ".join((_GRAFANA / "README.md").read_text(encoding="utf-8").split())

    for phrase in (
        "| 1 week or more",
        "| ≥ 1 week |",
        "| ∞ stopped |",
        "one symlog axis",
        "2 px lines without points, at most one point per minute",
        "worst 20 once for the whole time range",
    ):
        assert phrase in guide, phrase
    assert "per time step" not in guide


def test_bar_gauge_rows_have_one_fixed_height_that_fits_their_text() -> None:
    """Grafana otherwise scales rows and text to the panel, so a few rows render oversized; a row
    too short for its name above the bar clips the value inside the bar."""
    gauges = [p for p in _all_panels(_committed()["panels"]) if p["type"] == "bargauge"]

    assert gauges
    for gauge in gauges:
        options = gauge["options"]
        text = options["text"]
        assert options["sizing"] == "manual"
        assert options["minVizHeight"] == options["maxVizHeight"], gauge["title"]
        assert options["maxVizHeight"] >= text["titleSize"] + text["valueSize"] + 8, gauge["title"]
