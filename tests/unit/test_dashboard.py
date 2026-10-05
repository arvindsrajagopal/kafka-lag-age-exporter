"""The shipped Grafana dashboard: the committed JSON matches its generator, queries
use only metric names the exporter defines, and health panels take the worst of several shards."""

from __future__ import annotations

import importlib.util
import json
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

    assert len(ranked) == 4
    for expr in ranked:
        drawn, _, ranking = expr.partition(" and on(")
        assert ranking and "topk(" not in drawn, expr
        assert "@ end()" in ranking and "[$__range" in ranking, expr
        assert "topk(20, " in ranking, expr


def test_over_time_charts_share_line_style_legend_and_step() -> None:
    charts = _top_n_charts()

    assert len(charts) == 4  # lag age and lag, per group/topic and per partition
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


_LAG_AGE_METRICS = (
    "kafka_backlog_drain_lag_age_seconds",
    "kafka_backlog_drain_topic_lag_age_seconds",
)


def _lag_age_panels() -> list[dict[str, Any]]:
    return [
        p
        for p in _all_panels(_committed()["panels"])
        if any(m in t["expr"] for t in p.get("targets", []) for m in _LAG_AGE_METRICS)
    ]


def _lag_age_field(panel: dict[str, Any]) -> dict[str, Any]:
    """The lag-age field config: the panel defaults, or the table's "lag age" column."""
    for override in panel["fieldConfig"]["overrides"]:
        if override["matcher"]["options"] == "lag age":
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


def test_every_lag_age_panel_shows_one_value_rule() -> None:
    """The real value below the maximum history, "≥ 12 h" (red) at it: the same raw query, mapping,
    unit, automatic decimals and wording in all four lag-age panels."""
    generator = _generator()
    expected = [(generator.MAX_HISTORY, 1e300, "≥ 12 h", "red")]
    panels = _lag_age_panels()

    assert sorted(p["type"] for p in panels) == ["bargauge", "table", "timeseries", "timeseries"]
    for panel in panels:
        for target in panel["targets"]:
            assert "clamp_max(" not in target["expr"] and "Inf" not in target["expr"], panel[
                "title"
            ]
        field = _lag_age_field(panel)
        assert _value_ranges(field) == expected, panel["title"]
        assert field["unit"] == "s" and "decimals" not in field, panel["title"]
        assert generator.VALUE_NOTE in panel["description"], panel["title"]
        assert generator.GAP_NOTE in panel["description"], panel["title"]


def test_lag_age_bar_gauge_and_table_share_one_colour_scale() -> None:
    generator = _generator()
    coloured = [p for p in _lag_age_panels() if p["type"] != "timeseries"]

    assert len(coloured) == 2
    for panel in coloured:
        steps = _lag_age_field(panel)["thresholds"]["steps"]
        assert [(s["color"], s["value"]) for s in steps] == [
            ("green", None),
            ("yellow", generator.MINUTE),
            ("orange", 15 * generator.MINUTE),
            ("red", generator.HOUR),
        ], panel["title"]


def test_lag_age_charts_share_an_axis_that_fits_the_data_and_draws_zero() -> None:
    """Symlog draws 0 (caught up) and keeps a minute readable next to hours. Grafana sizes a
    symlog axis from the data and ignores soft limits, so neither may be set."""
    generator = _generator()
    charts = [p for p in _lag_age_panels() if p["type"] == "timeseries"]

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
        assert defaults["thresholds"]["steps"][1]["value"] == generator.HEALTHY, chart["title"]
        assert custom["thresholdsStyle"] == {"mode": "area"}, chart["title"]


def test_the_partition_table_marks_at_least_values() -> None:
    (table,) = [p for p in _lag_age_panels() if p["type"] == "table"]

    assert any("kafka_backlog_drain_lag_age_capped{" in t["expr"] for t in table["targets"])
    renamed = table["transformations"][1]["options"]["renameByName"]
    assert "at least" in renamed.values()
    (column,) = [
        o for o in table["fieldConfig"]["overrides"] if o["matcher"]["options"] == "at least"
    ]
    properties = {p["id"]: p["value"] for p in column["properties"]}
    assert properties["mappings"][0]["options"]["1"]["text"] == "yes"
    assert properties["custom.width"] >= 90  # the header is not clipped


def test_operator_guide_describes_the_dashboard_as_built() -> None:
    guide = " ".join((_GRAFANA / "README.md").read_text(encoding="utf-8").split())

    for phrase in (
        "| under 1 minute |",
        "| ≥ 12 h |",
        "marked in the per-partition table",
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
