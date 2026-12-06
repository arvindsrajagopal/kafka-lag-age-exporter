"""The shipped Grafana dashboard: the committed JSON matches its generator, queries
use only metric names the exporter defines, and health panels take the worst of several shards."""

from __future__ import annotations

import importlib.util
import json
import re
import subprocess
import sys
from pathlib import Path
from types import ModuleType
from typing import Any

from kafka_lag_age_exporter import metrics

_ROOT = Path(__file__).resolve().parents[2]
_GRAFANA = _ROOT / "deploy" / "grafana"
_METRIC = re.compile(r"\bkafka_lag_age_[a-z_]+")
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
    return (_GRAFANA / "lag-age.json").read_text(encoding="utf-8")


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
        assert f"min(kafka_lag_age_exporter_{metric}{{" in queries
        assert f"max(kafka_lag_age_exporter_{metric}{{" not in queries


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
    "kafka_lag_age_seconds",
    "kafka_lag_age_topic_seconds",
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


def test_every_lag_age_panel_shows_one_value_rule() -> None:
    """The real value everywhere, the same unit, automatic decimals and wording; no value mapping
    stands in for "at least", which comes from the exporter's own flag instead."""
    generator = _generator()
    panels = _lag_age_panels()

    assert sorted(p["type"] for p in panels) == ["bargauge", "table", "timeseries", "timeseries"]
    for panel in panels:
        for target in panel["targets"]:
            expr = target["expr"]
            assert "clamp_max(" not in expr and "Inf" not in expr, panel["title"]
        field = _lag_age_field(panel)
        texts = [m["options"]["result"]["text"] for m in field.get("mappings", [])]
        assert all(text == "" for text in texts), panel["title"]  # only the symlog tick blank
        assert field["unit"] == "s" and "decimals" not in field, panel["title"]
        assert generator.VALUE_NOTE in panel["description"], panel["title"]
        assert generator.GAP_NOTE in panel["description"], panel["title"]


def test_lower_bounds_are_marked_from_the_capped_flag_in_every_lag_age_panel() -> None:
    """Gauge rows and chart legends read "(at least)" and charts draw those lines dashed, for any
    configured maximum and after a restart; the table has its own column."""
    for panel in _lag_age_panels():
        expr = panel["targets"][0]["expr"]
        if panel["type"] == "table":
            continue
        assert (
            "kafka_lag_age_capped{" in expr or "kafka_lag_age_topic_capped{" in expr
        ) and '"bound", " (at least)"' in expr, panel["title"]
        assert panel["targets"][0]["legendFormat"].endswith("{{bound}}"), panel["title"]
        if panel["type"] == "timeseries":
            (override,) = panel["fieldConfig"]["overrides"]
            assert override["matcher"] == {"id": "byRegexp", "options": r".*\(at least\)$"}
            assert override["properties"][0]["id"] == "custom.lineStyle", panel["title"]


def test_a_tuned_dashboard_follows_the_collection_interval() -> None:
    """`--interval` prints a copy with a four-interval healthy band; the file keeps 15 s."""
    tuned = subprocess.run(  # noqa: S603 - this repo's own generator
        [sys.executable, str(_GRAFANA / "gen_dashboard.py"), "--interval", "30"],
        capture_output=True,
        text=True,
        check=True,
    )
    panels = _all_panels(json.loads(tuned.stdout)["panels"])
    charts = [p for p in panels if "grey zone" in p["title"]]

    assert charts
    for chart in charts:
        assert chart["fieldConfig"]["defaults"]["thresholds"]["steps"][1]["value"] == 120
    assert _generator().HEALTHY == 60
    assert _committed_text() == _generator().render()  # printing never touched the file


def test_the_lab_loads_the_dashboard_tuned_to_its_own_interval() -> None:
    """The lab's copy is the generator's output for the interval its exporters run."""
    lab = _ROOT / "dev" / "manual-lab"
    compose = (lab / "docker-compose.yml").read_text(encoding="utf-8")
    (interval,) = re.findall(r'COLLECTION_INTERVAL_SECONDS: "(\d+)"', compose)
    tuned = subprocess.run(  # noqa: S603 - this repo's own generator
        [sys.executable, str(_GRAFANA / "gen_dashboard.py"), "--interval", interval],
        capture_output=True,
        text=True,
        check=True,
    )

    assert "./grafana/lag-age-lab.json:/var/lib/grafana/shipped/" in compose
    copy = (lab / "grafana" / "lag-age-lab.json").read_text(encoding="utf-8")
    assert copy == tuned.stdout, (
        "regenerate: .venv/bin/python deploy/grafana/gen_dashboard.py --interval "
        f"{interval} > dev/manual-lab/grafana/lag-age-lab.json"
    )


def test_a_tuned_dashboard_rejects_an_interval_the_exporter_would_reject() -> None:
    for interval in ("0", "4", "61", "nan"):
        run = subprocess.run(  # noqa: S603 - this repo's own generator
            [sys.executable, str(_GRAFANA / "gen_dashboard.py"), "--interval", interval],
            capture_output=True,
            text=True,
            check=False,
        )
        assert run.returncode == 2 and run.stdout == "", interval


def test_lag_age_bar_gauge_and_table_share_one_colour_scale() -> None:
    generator = _generator()
    coloured = [p for p in _lag_age_panels() if p["type"] != "timeseries"]

    assert len(coloured) == 2
    for panel in coloured:
        steps = _lag_age_field(panel)["thresholds"]["steps"]
        assert [(s["color"], s["value"]) for s in steps] == [
            ("green", None),
            ("yellow", generator.HEALTHY),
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

    assert any("kafka_lag_age_capped{" in t["expr"] for t in table["targets"])
    renamed = table["transformations"][1]["options"]["renameByName"]
    assert "at least" in renamed.values()
    (column,) = [
        o for o in table["fieldConfig"]["overrides"] if o["matcher"]["options"] == "at least"
    ]
    properties = {p["id"]: p["value"] for p in column["properties"]}
    assert properties["mappings"][0]["options"]["1"]["text"] == "yes"
    assert properties["custom.width"] >= 90  # the header is not clipped


_PAIR_AGE = "max by (cluster, instance, consumer_group, topic) (kafka_lag_age_seconds{"


def _group_topic_panels(metric: str) -> list[dict[str, Any]]:
    return [
        p
        for p in _all_panels(_committed()["panels"])
        if "group/topic" in p["title"] or p["type"] == "bargauge"
        if any(metric in t["expr"] for t in p["targets"])
    ]


def test_group_topic_lag_age_panels_keep_a_topic_with_a_missing_partition_visible() -> None:
    """The strict topic series disappears when any partition has no value; the worst partition
    that has one is shown instead, and the state series marks the group/topic "(partial)"."""
    panels = _group_topic_panels("kafka_lag_age_seconds")

    assert sorted(p["type"] for p in panels) == ["bargauge", "timeseries"]
    for panel in panels:
        (target,) = panel["targets"]
        expr = target["expr"]
        assert _PAIR_AGE in expr and "kafka_lag_age_topic_" not in expr, panel["title"]
        assert 'state!="ok"} * 2) or (kafka_lag_age_state{' in expr, panel["title"]
        assert '"partial", " (partial)", "flags", "[23]"' in expr, panel["title"]
        assert "max by (cluster, instance, consumer_group, topic) (kafka_lag_age_capped{" in expr
        assert target["legendFormat"].endswith("{{partial}}{{bound}}"), panel["title"]
        assert "'(partial)'" in panel["description"], panel["title"]


def test_group_topic_marks_join_once_so_the_lag_age_aggregate_runs_once() -> None:
    """Stacked `or` fallbacks repeated the partition aggregate per mark; one join carries both."""
    by_type = {p["type"]: p for p in _group_topic_panels("kafka_lag_age_seconds")}
    gauge = by_type["bargauge"]["targets"][0]["expr"]
    chart = by_type["timeseries"]["targets"][0]["expr"]

    assert gauge.count("kafka_lag_age_seconds{") == 1
    assert chart.count(_PAIR_AGE) == 1
    assert chart.count("max_over_time(kafka_lag_age_seconds{") == 1
    for expr in (gauge, chart):
        assert expr.count("group_left(partial, bound)") == 1 and " or on(" not in expr
        assert expr.count("kafka_lag_age_capped{") == 1
    assert "right now" in by_type["bargauge"]["description"]
    assert "at that time" in by_type["timeseries"]["description"]
    assert "right now" not in _generator().PARTIAL_TREND_NOTE


def test_group_topic_flags_join_reads_the_state_and_capped_series_as_exported() -> None:
    """Not ok counts 2 and capped adds 1, so the marks need state at 1 and a capped twin."""
    flags = _generator()._FLAGS
    assert 'state!="ok"} * 2)' in flags
    assert 'state="ok"} * 0)' in flags
    assert "on(cluster, instance, consumer_group, topic)" in flags
    assert flags.count("kafka_lag_age_capped{") == 1


def test_selectors_list_every_partition_key_and_cascade() -> None:
    """The group/topic selectors read the per-partition state series, which every key has, so a
    topic whose partition has no value (or whose topic aggregate is missing) stays selectable."""
    variables = {v["name"]: v for v in _committed()["templating"]["list"]}
    sel = 'kafka_lag_age_state{instance=~"$instance"'

    assert variables["cluster"]["definition"] == f"label_values({sel}}}, cluster)"
    assert variables["group"]["definition"] == (
        f'label_values({sel},cluster=~"$cluster"}}, consumer_group)'
    )
    assert variables["topic"]["definition"] == (
        f'label_values({sel},cluster=~"$cluster",consumer_group=~"$group"}}, topic)'
    )
    for name in ("cluster", "group", "topic"):
        assert variables[name]["query"]["query"] == variables[name]["definition"]


def test_group_topic_backlog_keeps_the_strict_topic_metric() -> None:
    (panel,) = _group_topic_panels("kafka_lag_age_topic_offset_lag")

    expr = panel["targets"][0]["expr"]
    assert "max by" not in expr and "kafka_lag_age_state" not in expr
    assert "is omitted when any of its partitions is" in panel["description"]


def test_error_list_names_what_each_class_counts() -> None:
    """A list, not a table: a three-column table overflowed Grafana's 400 px description tooltip."""
    generator = _generator()
    rows = {
        line.removeprefix("- **").partition("**")[0]: line
        for line in generator.ERROR_ACTIONS.splitlines()
        if line.startswith("- **")
    }

    assert set(rows) == set(metrics._ERROR_CLASSES)
    assert "|" not in generator.ERROR_ACTIONS
    assert "setting or Kafka property" in rows["config"]
    assert "the previously loaded certificate stays in use" in rows["metrics_endpoint"]
    assert "scrape" not in rows["metrics_endpoint"]


def test_operator_guide_describes_the_dashboard_as_built() -> None:
    guide = " ".join((_GRAFANA / "README.md").read_text(encoding="utf-8").split())

    for phrase in (
        "| under 1 minute (four intervals) |",
        "(at least)",
        "--interval",
        "are drawn dashed on charts",
        "one symlog axis",
        "2 px lines without points, at most one point per minute",
        "worst 20 once for the whole time range",
        'marked "(partial)" when some do not',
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
