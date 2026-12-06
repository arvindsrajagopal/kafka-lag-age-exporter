# Prometheus alert rules

`rules.yml` is an example rule group (`kafka-lag-age`) for kafka-lag-age-exporter. It uses only
metrics the exporter exports (a unit test checks every name). Thresholds are starting points:
copy the file and tune them to your service levels.

## Load it

1. Copy `rules.yml` next to your Prometheus configuration and list it:
   ```yaml
   rule_files:
     - rules.yml
   ```
2. Check it: `promtool check rules rules.yml` (from a checkout, `make rules-check` runs it in a container).
3. Reload Prometheus (`SIGHUP`, or `POST /-/reload` with `--web.enable-lifecycle`).
4. Route the `severity` label (`critical`, `warning`) in Alertmanager.

With the Prometheus Operator, apply `deploy/k8s/prometheusrule.yaml` instead: the same rules as a
`PrometheusRule`.

`KafkaLagAgeExporterDown` matches `up{job="kafka-lag-age-exporter"}`: the job name in the main
README's scrape example and the Service name the shipped `deploy/k8s` ServiceMonitor uses. Edit
it only for a renamed Service, a custom `jobLabel`, or another scrape job name.

## Alerts

| Alert | Fires when | Severity | What to do |
|---|---|---|---|
| `KafkaLagAgeExporterDown` | Scrape fails for 5 min | critical | Process, network path, scrape mTLS certificates |
| `KafkaLagAgeExporterNotReady` | `kafka_lag_age_exporter_ready` 0 for 15 min | warning | Replay stuck, or cycles failing or late: `bootstrap_progress_ratio`, `last_collection_outcome`, the `collection degraded` log line |
| `KafkaLagAgeCollectionFailing` | `last_collection_outcome{outcome="failure"}` for 5 min | critical | `collection_errors_total` by `error_class`; README Troubleshooting |
| `KafkaLagAgeBusinessMetricsUnavailable` | No snapshot published, or only a stale one (grace mode), for 10 min | warning | As above; lag age alerts cannot fire meanwhile |
| `KafkaLagAgeHigh` | `max by (cluster, consumer_group, topic)(kafka_lag_age_seconds)` > 900 s for 5 min | warning | The group is slow or stopped on that topic |
| `KafkaLagAgeKeysNotOk` | Any partition of a group-topic not `ok` for 15 min | warning | Its lag age is missing, so `KafkaLagAgeHigh` cannot fire for it; `collection_errors_total` shows why |
| `KafkaLagAgeStateCapacityExceeded` | `state_capacity_exceeded` 1 for 5 min | warning | Raise `MAX_GROUP_PARTITIONS` or shard |
| `KafkaLagAgeOffsetsViewBehind` | `offsets_topic_max_view_behind_seconds` > 300 s for 10 min | warning | A transaction left open on `__consumer_offsets`; its keys read `stale` |

## Tuning

| Threshold | Default | Keep it |
|---|---|---|
| `KafkaLagAgeHigh` 900 s | 60 intervals at the 15 s default | Well above `COLLECTION_INTERVAL_SECONDS`: a healthy group on a busy partition reads one interval |
| `KafkaLagAgeOffsetsViewBehind` 300 s | 10 × the default `MAX_PAIR_SKEW_SECONDS` | Well above `MAX_PAIR_SKEW_SECONDS`, never `> 0`: it sits near one interval while transactions keep opening |
| `for:` durations | 5–15 min | Longer than a few cycles, so one partial cycle does not page |

- Alert per topic on `max by` over `kafka_lag_age_seconds`, not on `kafka_lag_age_topic_seconds`:
  a topic aggregate is published only when every partition has a value.
- A value with `kafka_lag_age_capped 1` is "at least"; after an exporter restart lag age is a
  lower bound, so `KafkaLagAgeHigh` fires late by up to its threshold.
- `KafkaLagAgeKeysNotOk` is suppressed per exporter `instance` during a complete failure or with
  no snapshot (every key reads `stale` then), so one outage raises one alert, not one per topic.
- `warmup` lasts one cycle, so `KafkaLagAgeKeysNotOk` ignores it at a 15 min `for:`;
  `reset` lasts while a committed offset is ahead of the high watermark.
- Several shards: every rule keeps `instance` or aggregates by `cluster`, so shards do not mask
  each other.

The dashboard that shows the same series is in [deploy/grafana](../grafana/README.md).
