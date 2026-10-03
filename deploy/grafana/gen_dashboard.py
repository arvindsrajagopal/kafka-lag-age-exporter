"""Generates backlog-drain.json, the importable Grafana dashboard. Run from the repo
root: .venv/bin/python deploy/grafana/gen_dashboard.py

Troubleshooting order, a data-source dropdown, Exporter/Cluster/group/topic filters on every
query, and top-N limits so large clusters stay fast. Uses only the exporter's metrics; the
committed-progress-rate panel needs DIAGNOSTIC_METRICS_ENABLED=true. Health panels take
the worst instance, so with several shards selected one unhealthy shard is never hidden."""

import json
from pathlib import Path
from typing import Any

Json = dict[str, Any]
Pos = tuple[int, int, int, int]  # x, y, width, height on the 24-column grid

DS = {"type": "prometheus", "uid": "${datasource}"}
EXP = 'instance=~"$instance"'  # health metrics carry only Prometheus's instance/job labels
SEL = f'{EXP},cluster=~"$cluster",consumer_group=~"$group",topic=~"$topic"'
TOP = 20  # group/topics or partitions per chart; keeps large clusters readable and fast
STAT_TEXT = 26
STEP = "1m"  # over-time charts: 4x the default collection interval, bounding query cost
LINE_STYLE = {"lineWidth": 2, "showPoints": "never"}
# Every panel shows drain times of a week or more as "≥ 1 week" (beyond that the number changes
# nothing an operator does) and +Inf (stopped) as "∞ stopped", drawn at INF_DRAW. A chart's log
# axis ends at the next power of ten above its data, so INF_DRAW is a power of ten with a whole
# decade (10^6 s, whose tick reads "≥ 1 week") between it and a week: a week-or-more line never
# raises the axis to a tick reading "∞ stopped", and nothing ever reaches months or years.
HOUR = 3600
WEEK = 7 * 24 * HOUR
INF_DRAW = 10**7
JITTER = 5  # s: below this, drain time is commit jitter (Kafka's auto-commit default is 5 s)
KEY = "cluster, instance, consumer_group, topic, partition"
PAIR_KEY = "cluster, instance, consumer_group, topic"
PAIR_LEGEND = "{{consumer_group}} / {{topic}}"
GAP_NOTE = (" A missing drain time is never zero: it is omitted while a partition is stale, "
            "unavailable or reset, or has backlog but under 60 s of history (warmup, e.g. after an "
            "exporter restart); zero backlog always shows 0. A group/topic is omitted when any of "
            "its partitions is, unless another of its partitions is stopped (then ∞). See "
            "Exporter internals.")
LAG_GAP_NOTE = (" A missing backlog is never zero: it is omitted while a partition is stale or "
                "unavailable, or its committed offset is ahead of the high watermark (reset); a "
                "group/topic is omitted when any of its partitions is. Backlog is shown during "
                "warmup.")
VALUE_NOTE = (f" Under {JITTER} s (green; the grey zone on charts): commit jitter, the consumer is "
              "caught up. Above that (yellow): real backlog; orange from an hour. '≥ 1 week' "
              "(orange): a week or more, including the exporter's MAX_DRAIN_TIME_SECONDS ceiling "
              "(default 30 days); still moving, slowly. '∞ stopped' (red, the top of a chart): backlog with no "
              "committed progress (paused, crashed, not committing, or held at an open "
              "transaction).")
panels: list[Json] = []
_next_id = [1]


def _id() -> int:
    _next_id[0] += 1
    return _next_id[0]


def panel(kind: str, title: str, targets: list[Json], pos: Pos, unit: str | None = None,
          description: str = "", into: list[Json] | None = None, **extra: Any) -> Json:
    x, y, w, h = pos
    p: Json = {
        "id": _id(), "type": kind, "title": title, "description": description, "datasource": DS,
        "gridPos": {"x": x, "y": y, "w": w, "h": h},
        "targets": [{"datasource": DS, "refId": chr(65 + i), **t} for i, t in enumerate(targets)],
        "fieldConfig": {"defaults": {}, "overrides": []},
        "options": {},
    }
    if unit:
        p["fieldConfig"]["defaults"]["unit"] = unit
    p.update(extra)
    (panels if into is None else into).append(p)
    return p


def row(title: str, y: int, collapsed: bool = False) -> list[Json]:
    """A row; returns the list a collapsed row's panels go into (unused for expanded rows)."""
    r: Json = {"id": _id(), "type": "row", "title": title, "collapsed": collapsed,
         "gridPos": {"x": 0, "y": y, "w": 24, "h": 1}, "panels": []}
    panels.append(r)
    panels_in_row: list[Json] = r["panels"]
    return panels_in_row


def thresholds(*steps: tuple[str, float | None]) -> Json:
    return {"mode": "absolute", "steps": [{"color": c, "value": v} for c, v in steps]}


def status_stat(title: str, expr: str, ok: str, bad: str, pos: Pos, description: str,
                into: list[Json] | None) -> Json:
    p = panel("stat", title, [{"expr": expr, "instant": True}], pos, description=description,
              into=into)
    p["fieldConfig"]["defaults"]["mappings"] = [{"type": "value", "options": {
        "1": {"text": ok, "color": "green", "index": 0},
        "0": {"text": bad, "color": "red", "index": 1}}}]
    p["options"] = {"colorMode": "background", "graphMode": "none", "textMode": "value",
                    "text": {"valueSize": STAT_TEXT}}
    return p


def trend(title: str, expr: str, pos: Pos, unit: str, description: str, legend: str,
          into: list[Json] | None = None, **defaults: Any) -> Json:
    p = panel("timeseries", title, [{"expr": expr, "legendFormat": legend}], pos, unit=unit,
              description=description, into=into)
    p["fieldConfig"]["defaults"].update(defaults)
    p["fieldConfig"]["defaults"]["custom"] = {**LINE_STYLE, **defaults.get("custom", {})}
    p["options"] = {"legend": {"displayMode": "table", "placement": "right", "calcs": ["lastNotNull"],
                               "sortBy": "Last *", "sortDesc": True},
                    "tooltip": {"mode": "multi", "sort": "desc"}}
    p["interval"] = STEP
    return p


def variable(name: str, label: str, query: str, hide: int = 0, include_all: bool = True) -> Json:
    return {"name": name, "label": label, "type": "query", "datasource": DS,
            "query": {"query": query, "refId": name}, "definition": query, "hide": hide,
            # allValue ".*": "All" stays one short regex at any scale and includes values that
            # appear after the options were loaded, so options load once (refresh 1, on open).
            "includeAll": include_all, "allValue": ".*", "multi": True, "refresh": 1, "sort": 1,
            "current": {"text": "All", "value": "$__all"} if include_all else {}}


DRAIN_MAPPINGS = [
    {"type": "range", "options": {"from": WEEK, "to": INF_DRAW - 1,
                                  "result": {"text": "≥ 1 week", "color": "orange", "index": 0}}},
    {"type": "range", "options": {"from": INF_DRAW, "to": 1e300,
                                  "result": {"text": "∞ stopped", "color": "red", "index": 1}}}]
DRAIN_THRESHOLDS = thresholds(("green", None), ("yellow", JITTER), ("orange", HOUR), ("red", INF_DRAW))
JITTER_ZONE = thresholds(("rgba(150, 150, 150, 0.18)", None), ("transparent", JITTER))
# Drain-time charts use a symlog axis: a linear one squashes every finite value flat under the ∞
# line, and log cannot draw 0, the normal caught-up value. Grafana sizes a symlog axis from the
# data alone (axisSoftMax is ignored; a fixed max would pin every chart at ∞), so the axis fits
# the data up to the next power of ten. min 0 keeps it from padding below zero, and the blank
# mapping hides the "-1 s" mirror tick the symlog scale still labels just under the plot.
DRAIN_CHART = {"mappings": [*DRAIN_MAPPINGS, {"type": "range", "options": {
                   "from": -1e300, "to": -1e-9, "result": {"text": "", "index": 2}}}],
               "thresholds": JITTER_ZONE, "min": 0,
               "custom": {"scaleDistribution": {"type": "symlog", "log": 10, "linearThreshold": 1},
                          "thresholdsStyle": {"mode": "area"}}}
COMMIT_NOTE = (" Consumers report (commit) their position only every few seconds (Kafka's "
               "auto-commit default: 5 s), so even a caught-up consumer shows up to one commit "
               "interval of records as lag, and sampling every collection interval (default "
               "15 s) turns that into small steps. Values closely match "
               "kafka-consumer-groups --describe (raw backlog also counts transaction markers).")


def shown(raw: str) -> str:
    """Drain time as every panel shows it: capped at WEEK, with +Inf drawn at INF_DRAW."""
    # `raw` may be a binary expression (`... and on(...) topk(...)`): bracket it, since `==`
    # binds tighter than `and` and would otherwise compare only its last operand.
    return f"(clamp_max(({raw}), {WEEK}) + (({raw}) == bool +Inf) * {INF_DRAW - WEEK})"


def drain(metric: str) -> str:
    return shown(f"{metric}{{{SEL}}}")


def worst(metric: str) -> str:
    """Each series' highest value over the whole dashboard time range, for ranking."""
    return f"max_over_time({metric}{{{SEL}}}[$__range] @ end())"


def top_over_range(series: str, ranking: str, by: str) -> str:
    """The TOP series ranked once over the whole time range, drawn at every step. A bare topk() in
    a time series panel re-ranks at every step, so a line breaks whenever its rank drops out."""
    return f"{series} and on({by}) topk({TOP}, {ranking})"


TOP_NOTE = f" Shows the worst {TOP}; narrow with the filters at the top to see others."
PEAK_NOTE = (f" Shows the {TOP} with the highest peak in the selected time range; narrow with the "
             "filters at the top to see others.")
ERROR_ACTIONS = """Errors the exporter hit in each recent window (about a minute at a 15 s scrape interval), by type.

| Type | Meaning | What to do |
|---|---|---|
| offset_stream | Fell behind reading consumer positions (\\_\\_consumer_offsets), or a record could not be decoded | A few right after a restart or broker failover: ignore. Persistent: check exporter CPU and network, or raise OFFSETS_CATCHUP_TIMEOUT_SECONDS; see the untrusted-partitions table |
| watermark | Could not read topic end offsets in time | Check broker health; at large scale shard the instance (Scaling and tuning in the README), or raise WATERMARK_COLLECTION_DEADLINE_SECONDS or COLLECTION_INTERVAL_SECONDS |
| connectivity | Cannot reach Kafka, or a request timed out | Check network, brokers, KAFKA_BOOTSTRAP_SERVERS. Occasional bursts on a large instance are timed-out watermark batches: see Scaling and tuning in the README |
| auth | TLS, SASL or permission failure | Check certificates or credentials and the exporter's required ACLs |
| config | Invalid setting | The exporter log names the setting |
| calculation | Positions and topic ends read too far apart (over MAX_PAIR_SKEW_SECONDS); those partitions marked untrusted | Usually follows slow cycles; check the freshness chart |
| metrics_endpoint | A /metrics scrape or certificate reload failed | Check Prometheus's client certificate and certificate rotation |"""

# 1. Drain time: the answer --------------------------------------------------------------------
row("Drain time", 0)
p = panel("bargauge", f"Current drain time (worst {TOP})",
          [{"expr": f"sort_desc(topk({TOP}, {drain('kafka_backlog_drain_topic_time_seconds')}))",
            "legendFormat": PAIR_LEGEND, "instant": True}],
          (0, 1, 8, 10), unit="s",
          description="Time to drain each group/topic's backlog at its recent committed-progress "
                      "rate (60 s window), right now." + VALUE_NOTE + GAP_NOTE + TOP_NOTE)
p["fieldConfig"]["defaults"].update({"mappings": DRAIN_MAPPINGS, "thresholds": DRAIN_THRESHOLDS,
                                     "color": {"mode": "thresholds"}, "min": 0, "max": HOUR})
# Bars top out at 1 h (the orange threshold) so one ∞ row cannot shrink every other bar to nothing;
# the value text shows the real number below a week, then "≥ 1 week" or "∞ stopped".
# One fixed row height for any number of rows: Grafana otherwise scales rows and text to fill the
# panel, so a few rows (one shard, one group) turn into oversized text. A 40 px row holds the name
# above a bar tall enough for its 14 px value; a full top-N scrolls instead of shrinking.
p["options"] = {"orientation": "horizontal", "displayMode": "basic", "showUnfilled": True,
                "valueMode": "color", "namePlacement": "top",
                "text": {"titleSize": 14, "valueSize": 14},
                "sizing": "manual", "minVizHeight": 40, "maxVizHeight": 40, "minVizWidth": 8,
                "reduceOptions": {"calcs": ["lastNotNull"], "fields": "", "values": False}}


def drain_trend(title: str, metric: str, by: str, pos: Pos, description: str, legend: str,
                into: list[Json] | None = None) -> Json:
    # The transform names its input twice, so it wraps the already-filtered TOP series: peak
    # memory stays one copy of the raw series; the selection and ranking scan run twice (CPU
    # and reads, not memory).
    drawn = shown(top_over_range(f"{metric}{{{SEL}}}", worst(metric), by))
    return trend(title, drawn, pos, "s",
                 description + " A line climbing out of the grey zone is real backlog."
                 + VALUE_NOTE + GAP_NOTE + PEAK_NOTE, legend, into, **DRAIN_CHART)


drain_trend(f"Drain time per group/topic (worst {TOP}; grey zone = commit jitter)",
            "kafka_backlog_drain_topic_time_seconds", PAIR_KEY, (8, 1, 16, 10),
            "Drain time per group/topic.", PAIR_LEGEND)
TOPIC_LAG = "kafka_backlog_drain_topic_offset_lag"
trend(f"Offset lag per group/topic (worst {TOP})",
      top_over_range(f"{TOPIC_LAG}{{{SEL}}}", worst(TOPIC_LAG), PAIR_KEY),
      (0, 11, 24, 8), "short",
      "Raw backlog per group/topic: high watermark minus committed offset. Drain time "
      "= backlog / committed progress rate. A caught-up consumer sits between 0 and about one "
      "commit interval of records; a line that keeps climbing is real backlog."
      + LAG_GAP_NOTE + COMMIT_NOTE + PEAK_NOTE, PAIR_LEGEND)

# 2. Per partition (collapsed) -----------------------------------------------------------------
inner = row("Per partition (drill down)", 19, collapsed=True)
drain_trend(f"Drain time per partition (worst {TOP}; grey zone = commit jitter)",
            "kafka_backlog_drain_time_seconds", KEY, (0, 20, 12, 9), "Per-partition drain time.",
            "{{consumer_group}} / {{topic}} / {{partition}}", into=inner)
KEY_LAG = "kafka_backlog_drain_offset_lag"
trend(f"Offset lag per partition (worst {TOP})",
      top_over_range(f"{KEY_LAG}{{{SEL}}}", worst(KEY_LAG), KEY),
      (12, 20, 12, 9), "short", "Per-partition raw backlog." + LAG_GAP_NOTE + PEAK_NOTE,
      "{{consumer_group}} / {{topic}} / {{partition}}", into=inner)
# One top 100 by drain time (with state attached via group_left), and the backlog of exactly those
# keys (`and on`), so both queries have the same rows and the merge lines them up.
WORST = f"topk(100, {drain('kafka_backlog_drain_time_seconds')})"
WITH_STATE = f" * on({KEY}) group_left(state) (kafka_backlog_drain_state{{{SEL}}} == 1)"
p = panel("table", "Per-partition state, backlog and drain time (worst 100 by drain time)",
          [{"expr": f"({WORST}){WITH_STATE}", "instant": True, "format": "table"},
           {"expr": f"(kafka_backlog_drain_offset_lag{{{SEL}}} and on({KEY}) {WORST}){WITH_STATE}",
            "instant": True, "format": "table"}],
          (0, 29, 24, 10), into=inner,
          description="Per-partition state, backlog and drain time." + VALUE_NOTE + GAP_NOTE
                      + " Partitions with no drain time are not listed here; see Untrusted "
                      "partitions under Exporter internals.",
          transformations=[
              {"id": "merge", "options": {}},
              {"id": "organize", "options": {
                  "excludeByName": {"Time": True, "instance": True, "job": True},
                  "indexByName": {"cluster": 0, "consumer_group": 1, "topic": 2, "partition": 3,
                                  "state": 4, "Value #B": 5, "Value #A": 6},
                  "renameByName": {"Value #A": "drain time", "Value #B": "backlog"}}},
              {"id": "sortBy", "options": {"sort": [{"field": "drain time", "desc": True}]}}])
p["fieldConfig"]["overrides"] = [{"matcher": {"id": "byName", "options": "drain time"}, "properties": [
    {"id": "unit", "value": "s"}, {"id": "mappings", "value": DRAIN_MAPPINGS},
    {"id": "thresholds", "value": DRAIN_THRESHOLDS},
    {"id": "custom.cellOptions", "value": {"type": "color-text"}}]}]
RATE = f"sum by (cluster, consumer_group, topic) (kafka_backlog_drain_committed_progress_rate{{{SEL}}})"
p = trend("Committed progress rate (requires DIAGNOSTIC_METRICS_ENABLED=true)",
          top_over_range(RATE, f"max_over_time(({RATE})[$__range:$__interval] @ end())",
                         "cluster, consumer_group, topic"),
          (0, 39, 24, 8), "rps",
          "Offsets committed per second over the 60 s progress window: the rate drain time "
          "divides by. Empty unless the exporter runs with DIAGNOSTIC_METRICS_ENABLED=true."
          f" Shows the {TOP} busiest (highest peak rate in the selected time range); narrow with "
          "the filters at the top to see others.", PAIR_LEGEND, into=inner)
p["fieldConfig"]["defaults"]["noValue"] = "Enable DIAGNOSTIC_METRICS_ENABLED on the exporter"

# 3. Exporter internals (collapsed): can the numbers be trusted, then performance -------------
inner = row("Exporter internals (status, errors, performance)", 20, collapsed=True)
SHARD_NOTE = " With several exporters selected, this shows the worst of them."
SHARD_NOTE_DOWN = SHARD_NOTE + " An exporter that stopped answering scrapes shows in the Exporter panel."
# An exporter whose scrape fails has no series at all, so min() alone would skip it: count any
# instance that reported exporter metrics in the last hour and is now down (Prometheus `up`) as 0.
DOWN = (f"(up{{{EXP}}} == 0 and on(instance) "
        f"last_over_time(kafka_backlog_drain_exporter_ready{{{EXP}}}[1h]))")
status_stat("Exporter", f"min(kafka_backlog_drain_exporter_ready{{{EXP}}} or on(instance) {DOWN})",
            "Ready", "Not ready",
            (0, 21, 4, 3), "Not ready: bootstrap replay still running, the last collection cycle "
            "failed, collection is overdue (over 2 × COLLECTION_INTERVAL_SECONDS), or an exporter "
            "that reported in the last hour no longer answers scrapes." + SHARD_NOTE, inner)
status_stat("Drain-time metrics", f"min(kafka_backlog_drain_exporter_business_metrics_available{{{EXP}}})",
            "Publishing", "Withheld", (4, 21, 4, 3),
            "The drain time, lag and state series." + SHARD_NOTE_DOWN + " Withheld: nothing valid to publish right now: "
            "bootstrap still running, no groups monitored, no valid partition this cycle, or a "
            "failed cycle with FAIL_CLOSED=true (the default: nothing rather than wrong values). "
            "With FAIL_CLOSED=false the last snapshot stays published for up to "
            "SNAPSHOT_GRACE_SECONDS after a failure.", inner)
p = panel("stat", "Last collection cycle",
          [{"expr": f"max by (outcome) (kafka_backlog_drain_exporter_last_collection_outcome{{{EXP}}}) == 1",
            "legendFormat": "{{outcome}}", "instant": True}], (8, 21, 4, 3), into=inner,
          description="success: every barrier and watermark request succeeded (excessive skew or a "
                      "decode error can still mark single partitions stale). partial: some failed; affected "
                      "partitions are stale or unavailable (see the table). failure: nothing "
                      "collected this cycle. unknown: no cycle has finished yet (just started). "
                      "With several exporters selected, every current outcome is listed.")
p["fieldConfig"]["defaults"]["mappings"] = [{"type": "value", "options": {
    "1": {"color": "text", "index": 0}}}]
p["options"] = {"colorMode": "none", "graphMode": "none", "textMode": "name",
                "text": {"valueSize": STAT_TEXT}}
p = panel("stat", "Untrusted partitions",
          # 0 only once bootstrap is complete: before that the state series do not exist yet, and
          # "0 untrusted" would claim a certainty the exporter does not have.
          [{"expr": f'count(kafka_backlog_drain_state{{{SEL},state!="ok"}}) or (vector(0) and on() '
                    f'min(kafka_backlog_drain_exporter_bootstrap_complete{{{EXP}}}) == 1)',
            "instant": True}],
          (12, 21, 4, 3), into=inner,
          description="Group-partitions whose values are stale, warming up, reset or unavailable. "
                      "The table below names them and why.")
p["fieldConfig"]["defaults"].update({"thresholds": thresholds(("green", None), ("red", 1)),
                                     "color": {"mode": "thresholds"}})
p["fieldConfig"]["defaults"]["noValue"] = "Not known yet"
p["options"] = {"colorMode": "background", "graphMode": "none", "text": {"valueSize": STAT_TEXT}}
p = panel("timeseries", "Collection errors (recent window)",
          [{"expr": f"sum by (error_class) (increase(kafka_backlog_drain_exporter_collection_errors_total{{{EXP}}}[$__rate_interval])) > 0",
            "legendFormat": "{{error_class}}"}], (16, 21, 8, 7), into=inner,
          description=ERROR_ACTIONS)
p["fieldConfig"]["defaults"].update({"noValue": "No errors", "min": 0, "decimals": 0,
                                     "custom": {"drawStyle": "bars", "fillOpacity": 60,
                                                "lineWidth": 1}})
p = panel("table", "Untrusted partitions: which and why (first 100)",
          [{"expr": f'topk(100, kafka_backlog_drain_state{{{SEL},state!="ok"}} == 1)', "instant": True,
            "format": "table"}], (0, 24, 16, 4), into=inner,
          transformations=[{"id": "organize", "options": {
              "excludeByName": {"Time": True, "Value": True, "__name__": True, "instance": True,
                                "job": True}}}])
p["fieldConfig"]["defaults"]["noValue"] = ("None: every partition is ok (or bootstrap still "
                                           "running: see Bootstrap below)")
status_stat("Bootstrap", f"min(kafka_backlog_drain_exporter_bootstrap_complete{{{EXP}}})", "Complete",
            "Replaying", (0, 28, 8, 3),
            "Replay of __consumer_offsets finished (every partition caught up once)." + SHARD_NOTE_DOWN,
            inner)
p = panel("stat", "Bootstrap progress",
          [{"expr": f"min(kafka_backlog_drain_exporter_bootstrap_progress_ratio{{{EXP}}})", "instant": True}],
          (8, 28, 8, 3), unit="percentunit", into=inner)
p["options"] = {"graphMode": "none", "text": {"valueSize": STAT_TEXT}}
p = panel("stat", "Monitored",
          [{"expr": f"sum(kafka_backlog_drain_exporter_groups_monitored{{{EXP}}})",
            "legendFormat": "groups", "instant": True},
           {"expr": f"sum(kafka_backlog_drain_exporter_group_partitions_monitored{{{EXP}}})",
            "legendFormat": "group-partitions", "instant": True}], (16, 28, 8, 3), into=inner,
          description="Summed over the selected exporters. Group-partitions are exact; with shards "
                      "split by topic, a group read on two shards counts once per shard.")
p["fieldConfig"]["defaults"].update({"color": {"mode": "fixed", "fixedColor": "text"}})
p["options"] = {"graphMode": "none", "textMode": "value_and_name", "colorMode": "value",
                "orientation": "horizontal", "text": {"valueSize": STAT_TEXT, "titleSize": 12}}
panel("timeseries", "Freshness: worst age and skew (recent window)",
      [{"expr": f"max(max_over_time(kafka_backlog_drain_exporter_max_committed_offset_age_seconds{{{EXP}}}[$__rate_interval]))",
        "legendFormat": "committed-offset view age"},
       {"expr": f"max(max_over_time(kafka_backlog_drain_exporter_max_watermark_age_seconds{{{EXP}}}[$__rate_interval]))",
        "legendFormat": "watermark age"},
       {"expr": f"max(max_over_time(kafka_backlog_drain_exporter_max_pair_skew_seconds{{{EXP}}}[$__rate_interval]))",
        "legendFormat": "pair skew"}],
      (0, 31, 12, 6), into=inner, fieldConfig={"defaults": {"unit": "s", "custom": LINE_STYLE},
                                                         "overrides": []},
      description="Ages rise from 0 to about one collection interval and reset every cycle; this "
                  "shows the worst in each window. Partitions go stale when pair skew exceeds "
                  "MAX_PAIR_SKEW_SECONDS.")
panel("timeseries", "Cycle and watermark phase duration (p95)",
      [{"expr": f"histogram_quantile(0.95, sum by (le) (rate(kafka_backlog_drain_exporter_collection_duration_seconds_bucket{{{EXP}}}[5m])))",
        "legendFormat": "collection cycle"},
       {"expr": f"histogram_quantile(0.95, sum by (le) (rate(kafka_backlog_drain_exporter_watermark_phase_duration_seconds_bucket{{{EXP}}}[5m])))",
        "legendFormat": "watermark phase"}], (12, 31, 12, 6), into=inner,
      fieldConfig={"defaults": {"unit": "s", "custom": LINE_STYLE}, "overrides": []},
      description="Should stay well under COLLECTION_INTERVAL_SECONDS; a cycle that overruns "
                  "makes the next one skip.")

dashboard = {
    "__requires": [
        {"type": "grafana", "id": "grafana", "name": "Grafana", "version": "10.0.0"},
        {"type": "datasource", "id": "prometheus", "name": "Prometheus", "version": "1.0.0"},
        {"type": "panel", "id": "bargauge", "name": "Bar gauge", "version": ""},
        {"type": "panel", "id": "stat", "name": "Stat", "version": ""},
        {"type": "panel", "id": "table", "name": "Table", "version": ""},
        {"type": "panel", "id": "timeseries", "name": "Time series", "version": ""},
    ],
    "uid": "kafka-backlog-drain",
    "title": "Kafka consumer backlog drain time",
    "description": "Drain time, lag and exporter health from backlog-drain-exporter.",
    "tags": ["kafka", "backlog-drain"],
    "timezone": "browser",
    "schemaVersion": 39,
    "version": 1,
    "editable": True,
    "graphTooltip": 1,
    "refresh": "30s",
    "time": {"from": "now-1h", "to": "now"},
    "timepicker": {"refresh_intervals": ["15s", "30s", "1m", "5m", "15m", "30m", "1h"]},
    "annotations": {"list": [
        {"builtIn": 1, "datasource": {"type": "grafana", "uid": "-- Grafana --"}, "enable": True,
         "hide": True, "iconColor": "rgba(0, 211, 255, 1)", "name": "Annotations & Alerts",
         "type": "dashboard"}]},
    "templating": {"list": [
        {"name": "datasource", "label": "Data source", "type": "datasource", "query": "prometheus",
         "refresh": 1, "current": {}, "hide": 0, "includeAll": False, "multi": False},
        variable("instance", "Exporter", "label_values(kafka_backlog_drain_exporter_ready, instance)"),
        variable("cluster", "Cluster",
                 'label_values(kafka_backlog_drain_topic_offset_lag{instance=~"$instance"}, cluster)'),
        variable("group", "Consumer group",
                 'label_values(kafka_backlog_drain_topic_offset_lag{instance=~"$instance",cluster=~"$cluster"}, consumer_group)'),
        variable("topic", "Topic",
                 'label_values(kafka_backlog_drain_topic_offset_lag{instance=~"$instance",cluster=~"$cluster",'
                 'consumer_group=~"$group"}, topic)'),
    ]},
    "panels": panels,
}

OUT = Path(__file__).with_name("backlog-drain.json")


def render() -> str:
    return json.dumps(dashboard, indent=2, ensure_ascii=False) + "\n"


if __name__ == "__main__":
    OUT.write_text(render())
    print(f"wrote {OUT} ({len(panels)} top-level panels)")
