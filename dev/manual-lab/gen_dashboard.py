"""Generates grafana/dashboards/lab-load.json, the lab-only companion to the shipped dashboard
(deploy/grafana, the lab's home dashboard). Run from the repo root:
.venv/bin/python dev/manual-lab/gen_dashboard.py (Grafana reloads it within ~10 s).

It shows only what the shipped dashboard cannot: the load generator's produce and consume
rates, with every ./lab action as a marker, so a change in load can be lined up with its
effect on drain time."""

import json

DS = {"type": "prometheus", "uid": "prometheus"}


def rate_panel(panel_id, title, expr, legend, x):
    return {
        "id": panel_id,
        "type": "timeseries",
        "title": title,
        "datasource": DS,
        "gridPos": {"x": x, "y": 0, "w": 12, "h": 9},
        "targets": [{"datasource": DS, "refId": "A", "expr": expr, "legendFormat": legend}],
        "fieldConfig": {"defaults": {"unit": "rps", "min": 0}, "overrides": []},
        "options": {
            "legend": {"displayMode": "table", "placement": "bottom", "calcs": ["lastNotNull"]},
            "tooltip": {"mode": "multi", "sort": "desc"},
        },
    }


dashboard = {
    "uid": "backlog-drain-lab-load",
    "title": "Lab load (manual lab only)",
    "tags": ["backlog-drain", "lab"],
    "timezone": "browser",
    "schemaVersion": 39,
    "version": 1,
    "refresh": "5s",
    "time": {"from": "now-15m", "to": "now"},
    "links": [
        {
            "title": "Kafka consumer backlog drain time",
            "type": "link",
            "icon": "dashboard",
            "url": "/d/kafka-backlog-drain",
        }
    ],
    "annotations": {
        "list": [
            {
                "datasource": {"type": "grafana", "uid": "-- Grafana --"},
                "enable": True,
                "iconColor": "#FF9830",
                "name": "Lab actions",
                "target": {"limit": 200, "matchAny": True, "tags": ["lab"], "type": "tags"},
            },
        ]
    },
    "panels": [
        rate_panel(
            1,
            "Produce rate by topic",
            "sum by (topic) (rate(lab_produced_records_total[30s]))",
            "{{topic}}",
            0,
        ),
        rate_panel(
            2,
            "Consume (processing) rate by group",
            "sum by (consumer_group) (rate(lab_consumed_records_total[30s]))",
            "{{consumer_group}}",
            12,
        ),
    ],
}

with open("dev/manual-lab/grafana/dashboards/lab-load.json", "w") as out:
    json.dump(dashboard, out, indent=2, ensure_ascii=False)
    out.write("\n")
print("wrote dev/manual-lab/grafana/dashboards/lab-load.json")
