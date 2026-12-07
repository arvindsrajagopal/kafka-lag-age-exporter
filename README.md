# Kafka Lag Age Exporter

A Prometheus exporter that reports, for every Kafka consumer group, how far behind it is in
records and for how long, per `(consumer_group, topic, partition)`:

```
kafka_lag_age_offset_lag{cluster="prod",consumer_group="orders",partition="0",topic="orders"} 1200.0
kafka_lag_age_seconds{cluster="prod",consumer_group="orders",partition="0",topic="orders"} 45.0
```

Lag age is how long the topic's end has been ahead of the group: about how long ago the producer
wrote the next record the group still has to process. It is measured from the exporter's own
high-watermark observations, errs high rather than low, and does not predict catch-up time. The
exporter is read-only: it learns committed offsets by replaying Kafka's internal
`__consumer_offsets` topic, asks brokers only for high watermarks, never joins a group, never
commits, and never reads application records. How it works, with diagrams and every timeout:
[`docs/design.md`](docs/design.md).

**Contents:** [Support](#support-and-affiliation) · [Requirements](#requirements) · [Before you
deploy](#before-you-deploy) · [Try it locally](#1-try-it-locally) · [Docker](#2-docker-against-your-cluster) ·
[Kubernetes](#3-kubernetes) · [Linux systemd](#4-linux-with-systemd) · [macOS](#5-macos-direct-install) ·
[Development](#6-development) · [Configuration](#configuration) · [Prometheus and probes](#prometheus-and-probes) ·
[Metrics](#metrics) · [Scaling](#scaling-and-tuning) · [Troubleshooting](#troubleshooting) ·
[Limitations](#known-limitations) · [Upgrading](#upgrading-from-100)

## Support and affiliation
An independent, personal open-source project: not affiliated with, endorsed by, or supported by
Confluent, Inc. or the Apache Software Foundation. Support is best effort through GitHub issues,
with no SLA; report security issues privately as described in `SECURITY.md`. Test it in your
environment, build and scan your own image (`make audit`, `make scan`), and keep it up to date.
Problems with your Kafka cluster or the client library go to their usual channels. Confluent,
Confluent Platform, Apache Kafka, and Kafka are trademarks of their respective owners, used here
only to describe compatibility.

## Requirements
| Item | Supported |
|---|---|
| Kafka | Confluent Platform 7.9 – 8.3 (Apache Kafka 3.9 / 4.x brokers) |
| Runtime | Python 3.14 with `confluent-kafka` 2.15.1 (librdkafka 2.15.1), or the container image |
| Container | Docker (Desktop, or Engine with BuildKit); tested on macOS arm64, and the `linux/amd64` image |
| Kubernetes | Tested on kind, Kubernetes 1.36. OpenShift is not tested (see [Kubernetes](#3-kubernetes)) |
| Direct install | Linux x86_64 / aarch64 with glibc 2.28+ (RHEL 8+, Debian 10+, Ubuntu 20.04+); macOS 13+ on Apple Silicon |
| Not supported directly | Windows, Intel Macs, Alpine and other musl Linux: use the container |

## Before you deploy
Every path except [Try it locally](#1-try-it-locally) needs these three things.

**1. A Kafka principal with these ACLs** (nothing more):

| Resource | Operation | Why |
|---|---|---|
| Topic `__consumer_offsets` | `Read` | Replays committed offsets |
| Group `MONITORING_GROUP_ID` (literal; default `kafka-lag-age-exporter-<CLUSTER_NAME>`) | `Describe` | librdkafka looks up its coordinator; the exporter never commits |
| Every monitored application topic (literal, prefixed or `*`) | `Describe` | High-watermark (ListOffsets) and metadata requests |

With RBAC, grant `DeveloperRead` on the same resources (no predefined role grants `Describe`
alone; the extra `Read` is never used). Read access to `__consumer_offsets` reveals every
group, topic and committed offset on the cluster: scope the principal accordingly.

**2. Certificates for `/metrics`.** `/metrics` is served only over mutual TLS: a server
certificate for the exporter, and a client certificate for Prometheus signed by a CA the
exporter trusts. Use your organisation's PKI in production. For a test setup (OpenSSL 3;
on macOS `brew install openssl@3`), one private CA can sign both. `subjectAltName` must list every name or IP Prometheus
connects to: add yours (e.g. `,DNS:exporter.example.internal,IP:10.0.0.5`) to the one below:

```bash
mkdir -m 700 -p ~/kafka-lag-age-certs && cd ~/kafka-lag-age-certs
openssl req -x509 -newkey rsa:2048 -nodes -days 365 -subj "/CN=exporter-test-ca" \
  -addext "basicConstraints=critical,CA:TRUE" -addext "keyUsage=critical,keyCertSign,cRLSign" \
  -keyout ca.key -out ca.crt
openssl req -newkey rsa:2048 -nodes -subj "/CN=kafka-lag-age-exporter" -keyout server.key -out server.csr
openssl x509 -req -in server.csr -CA ca.crt -CAkey ca.key -CAcreateserial -days 365 -out server.crt \
  -extfile <(printf "subjectAltName=DNS:localhost,IP:127.0.0.1\nextendedKeyUsage=serverAuth\nauthorityKeyIdentifier=keyid,issuer\n")
openssl req -newkey rsa:2048 -nodes -subj "/CN=prometheus" -keyout client.key -out client.csr
openssl x509 -req -in client.csr -CA ca.crt -CAkey ca.key -CAcreateserial -days 365 -out client.crt \
  -extfile <(printf "extendedKeyUsage=clientAuth\nauthorityKeyIdentifier=keyid,issuer\n")
cd -
```

The exporter gets only `server.crt`, `server.key` and `ca.crt`; Prometheus gets `client.crt`,
`client.key` and `ca.crt`. `ca.key` signs certificates the exporter trusts: keep it offline,
and keep every key out of images and repositories.

**3. Network placement.** Both listeners need an explicit bind address (`METRICS_HOST`,
`PROBE_HOST`); bind a private interface and never expose `/metrics` publicly.

## 1. Try it locally
The demo lab starts a 3-broker CP 8.3 cluster (mTLS, ACLs), a load generator, two exporter shards,
Prometheus and Grafana with the shipped dashboard. Needs Docker, `make`, `git`, `openssl`, Python 3.14.

```bash
git clone https://github.com/arvindsrajagopal/kafka-lag-age-exporter.git && cd kafka-lag-age-exporter
make setup                       # Python environment for the lab's helper scripts
make lab-up                      # builds the image, waits until both exporters are ready
open http://127.0.0.1:13000      # Grafana (Linux: xdg-open); dashboard "Kafka consumer backlog and lag age"
dev/manual-lab/lab help          # change the load and watch the dashboard react
make lab-down                    # stop and delete the lab
```

Confirm: `dev/manual-lab/lab verify` checks both shards and every dashboard query.
More scenarios: [`dev/manual-lab/README.md`](dev/manual-lab/README.md).

## 2. Docker against your cluster
Prerequisites: [Before you deploy](#before-you-deploy), Docker, `make`, `git`, `curl`, and a
clone of this repository (commands run from its root).

1. Build the image and check it for known CVEs (`make scan` builds it first; add
   `IMAGE_PLATFORM=linux/amd64` when the host that runs it has a different CPU):
   ```bash
   make scan
   ```
2. Write the settings to `~/kafka-lag-age-certs/exporter.env`, outside the clone so the password
   is never committed (`chmod 600` it; see [Configuration](#configuration)).
   Kafka settings are `KAFKA_` plus the librdkafka property in upper case with `_` for `.`:
   ```bash
   CLUSTER_NAME=prod
   KAFKA_BOOTSTRAP_SERVERS=broker1:9093,broker2:9093
   KAFKA_SECURITY_PROTOCOL=SASL_SSL
   KAFKA_SASL_MECHANISM=SCRAM-SHA-512
   KAFKA_SASL_USERNAME=kafka-lag-age-exporter
   KAFKA_SASL_PASSWORD=...
   KAFKA_SSL_CA_LOCATION=/etc/kafka-lag-age-exporter/kafka-tls/ca.crt
   METRICS_HOST=0.0.0.0
   PROBE_HOST=0.0.0.0
   METRICS_TLS_CERT_FILE=/etc/kafka-lag-age-exporter/metrics-tls/server.crt
   METRICS_TLS_KEY_FILE=/etc/kafka-lag-age-exporter/metrics-tls/server.key
   METRICS_CLIENT_CA_FILE=/etc/kafka-lag-age-exporter/metrics-tls/ca.crt
   ```
   `0.0.0.0` is the container's own interface; `-p` in step 4 decides what the host exposes.
   `docker inspect` shows these values: to keep the password out of it, put the Kafka settings
   in a librdkafka `key=value` file mounted read-only and set `KAFKA_PROPERTIES_FILE` instead.
3. Put only the exporter's three certificate files in their own directory. The container runs as
   uid 10001; on Linux the mount keeps host owners and modes, so give that uid read access:
   ```bash
   sudo install -d -m 0750 -o root -g 10001 /etc/kafka-lag-age-exporter/metrics-tls
   sudo install -m 0640 -o root -g 10001 ~/kafka-lag-age-certs/{server.crt,server.key,ca.crt} \
     /etc/kafka-lag-age-exporter/metrics-tls/
   ```
   Docker Desktop on macOS needs no ownership change: `mkdir -m 700 ~/kafka-lag-age-exporter-tls`,
   copy the three files there, and mount that directory in step 4.
4. Run it, mounting the directory read-only (if Kafka uses TLS, also mount the directory holding
   its CA, named `ca.crt`: `-v /path/to/kafka-ca-dir:/etc/kafka-lag-age-exporter/kafka-tls:ro`). Replace
   `127.0.0.1` in `-p` with the private address Prometheus scrapes:
   ```bash
   docker run -d --name kafka-lag-age-exporter --read-only --env-file ~/kafka-lag-age-certs/exporter.env \
     -v /etc/kafka-lag-age-exporter/metrics-tls:/etc/kafka-lag-age-exporter/metrics-tls:ro \
     -p 127.0.0.1:9443:9443 -p 127.0.0.1:8080:8080 kafka-lag-age-exporter:dev
   ```
5. Confirm from the host, at the address you set in `-p` (the first `ok` may take seconds while it replays):
   ```bash
   curl -s http://127.0.0.1:8080/readyz        # ok
   curl -s --cacert ~/kafka-lag-age-certs/ca.crt --cert ~/kafka-lag-age-certs/client.crt \
     --key ~/kafka-lag-age-certs/client.key https://localhost:9443/metrics | grep offset_lag
   ```

Common problems: `docker logs kafka-lag-age-exporter` (JSON lines) and [Troubleshooting](#troubleshooting).

## 3. Kubernetes
Step-by-step guide: [`deploy/k8s/README.md`](deploy/k8s/README.md): build and push the image,
certificates, Secrets, ConfigMap, apply, verify. Plain manifests, no operator needed: one
Deployment with `replicas: 1` and `strategy: Recreate` (never more replicas; shard instead),
non-root, read-only root filesystem, and an optional Prometheus Operator ServiceMonitor.
OpenShift is not tested: its default `restricted-v2` SCC assigns a UID from the namespace's range
and rejects the example's fixed `runAsUser: 10001`, so adapt the security context there. For a
Kafka cluster run by CFK, CFK 3.3.x covers CP 7.9 – 8.3; the exporter needs no CFK CRDs.

## 4. Linux with systemd
Prerequisites: [Before you deploy](#before-you-deploy), a system-wide Python 3.14 (a
distribution package, not one under `/home`: the unit sets `ProtectHome=true`), root access,
and a clone of this repository (commands run from its root):
```bash
sudo useradd --system --no-create-home --shell /usr/sbin/nologin exporter
sudo python3.14 -m venv /opt/kafka-lag-age-exporter/venv
sudo /opt/kafka-lag-age-exporter/venv/bin/pip install .
sudo install -d -m 0750 -o root -g exporter /etc/kafka-lag-age-exporter \
  /etc/kafka-lag-age-exporter/metrics-tls /etc/kafka-lag-age-exporter/kafka-tls
sudo install -m 0640 -o root -g exporter ~/kafka-lag-age-certs/{server.crt,server.key,ca.crt} \
  /etc/kafka-lag-age-exporter/metrics-tls/
sudo install -m 0640 -o root -g exporter kafka-ca.crt /etc/kafka-lag-age-exporter/kafka-tls/ca.crt  # if Kafka uses TLS
sudo install -m 0640 -o root -g exporter ~/kafka-lag-age-certs/exporter.env /etc/kafka-lag-age-exporter/
sudo install -m 0644 deploy/systemd/kafka-lag-age-exporter.service /etc/systemd/system/
sudo systemctl daemon-reload && sudo systemctl enable --now kafka-lag-age-exporter
```

`exporter.env` is the file from [Docker](#2-docker-against-your-cluster) step 2, with
`METRICS_HOST`/`PROBE_HOST` set to the host's private address. Confirm with
`systemctl status kafka-lag-age-exporter` and the two `curl` commands from Docker step 5, using
that address. Logs: `journalctl -u kafka-lag-age-exporter`. The unit's hardening and the file
layout: [`deploy/systemd/README.md`](deploy/systemd/README.md).

## 5. macOS direct install
For Apple Silicon (Intel Macs: use Docker). Prerequisites: `brew install python@3.14`, and a
clone of this repository (commands run from its root).
```bash
python3.14 -m venv .venv && .venv/bin/pip install .
set -a && source ~/kafka-lag-age-certs/exporter.env && set +a
.venv/bin/kafka-lag-age-exporter
```

Use the `exporter.env` from [Docker](#2-docker-against-your-cluster) step 2 with
`METRICS_HOST=127.0.0.1`, `PROBE_HOST=127.0.0.1`, and the certificate paths pointing at
`~/kafka-lag-age-certs`. `source` runs the file through the shell: single-quote values that
contain `$` or spaces. Confirm with the two `curl` commands from Docker step 5. Stop it with
`pkill -TERM -f bin/kafka-lag-age-exporter`: SIGTERM shuts down cleanly with exit code 0.

## 6. Development
Prerequisites: Docker (Compose v2), `make`, `git`, `openssl`, Python 3.14. `make help` lists every target.

| Command | What it does |
|---|---|
| `make setup` | Creates `.venv` with the pinned dependencies |
| `make verify` | Lint, `mypy --strict`, unit tests; run before every commit |
| `make up PROFILE=cp83`, `make itest PROFILE=cp83`, `make down PROFILE=cp83`; `make itest-all` | Local single-broker cluster at `localhost:19092` (`cp80` :19094, `cp79` :19093) and its integration tests; `itest-all` runs every CP version (starts and stops each) |
| `make env-up ENV=tls`, `make itest-env ENV=tls`, `make env-down ENV=tls` | Suites for `tls`, `sasl`, `authorizer` (and `bench3`, the scale bench) |
| `make image`, `make scan`, `make audit` | Image build (`:dev`, plus `:<version>-<git revision>` from a clean commit, stamped into `build_info`) and known-CVE checks (need internet) |
| `make lab-up` / `make lab-down` | The demo lab from [Try it locally](#1-try-it-locally) |
| `.venv/bin/python deploy/grafana/gen_dashboard.py` | Regenerates the dashboard after a change to it; a unit test fails if the committed JSON differs |

## Configuration
Environment variables; times in seconds unless named otherwise. An invalid value (`nan` and `inf`
too) stops the exporter at start-up with one JSON error line naming the setting or Kafka property,
exit code 2.

| Setting | Default | Rule |
|---|---|---|
| `CLUSTER_NAME` | required | Value of the `cluster` label |
| `MONITORING_GROUP_ID` | `kafka-lag-age-exporter-<CLUSTER_NAME>` | Never committed; excluded from monitoring; must not be empty |
| `METRICS_HOST` / `METRICS_PORT` | required / `9443` | No wildcard default. Port 1–65535 |
| `METRICS_TLS_CERT_FILE`, `METRICS_TLS_KEY_FILE`, `METRICS_CLIENT_CA_FILE` | required | Readable at start-up |
| `METRICS_TLS_RELOAD_INTERVAL_SECONDS` | `60` | ≥ 1. Changed files are reloaded without a restart; a failed reload keeps the old ones and counts a `metrics_endpoint` error |
| `PROBE_HOST` / `PROBE_PORT` | required / `8080` | Port 1–65535; not the same host and port as the metrics listener |
| `COLLECTION_INTERVAL_SECONDS` | `15` | 5 – 60; above 12 at the other defaults (budget rule below). Changed: tune the dashboard ([deploy/grafana](deploy/grafana/README.md)) |
| `OFFSETS_CATCHUP_TIMEOUT_SECONDS` | `3` | 1 – interval / 3 |
| `WATERMARK_COLLECTION_DEADLINE_SECONDS` | interval / 2 | catch-up + deadline + request timeout < interval |
| `WATERMARK_REQUEST_TIMEOUT_MS` | `3000` | Above 0 and below the deadline |
| `WATERMARK_BATCH_SIZE` | `5000` | 100 – 50000 topic-partitions per request |
| `MAX_WATERMARK_BATCHES_IN_FLIGHT` | `8` | 1 – 32 |
| `MAX_PAIR_SKEW_SECONDS` | max(30, 2 × interval) | ≥ 2 × interval unless `ALLOW_PAIR_SKEW_BELOW_RECOMMENDED=true` |
| `FAIL_CLOSED` / `SNAPSHOT_GRACE_SECONDS` | `true` / `0` | Grace ≥ 0; `FAIL_CLOSED=false` requires a grace above 0 |
| `LAG_AGE_FINE_HISTORY_SECONDS` | `3600` | Watermark history kept at every cycle; ≥ 4 × interval and ≤ max history |
| `LAG_AGE_COARSE_STEP_SECONDS` | `900` | Spacing of older history, interval – fine history; lag ages older than the fine history read up to one step high |
| `LAG_AGE_MAX_HISTORY_SECONDS` | `43200` (12 h) | Fine history – 7 days; older lag ages read "at least" this. The three together may keep at most 2000 entries per topic-partition |
| `MAX_GROUP_PARTITIONS` | `50000` | Keys per instance; new keys beyond it are rejected, never evicting |
| `STATE_GC_CYCLES` / `LOG_LEVEL` | `20` / `INFO` | `STATE_GC_CYCLES` ≥ 2; `LOG_LEVEL` one of DEBUG, INFO, WARNING, ERROR, CRITICAL |
| `GROUP_ALLOWLIST`, `GROUP_DENYLIST`, `TOPIC_ALLOWLIST`, `TOPIC_DENYLIST` | empty (all) | Comma-separated regexes, full match; deny wins |
| `DIAGNOSTIC_METRICS_ENABLED` | `false` | Adds raw per-key inputs (offsets, ages) |

**Kafka client properties:** any `KAFKA_<NAME>` variable becomes a librdkafka property
(`KAFKA_BOOTSTRAP_SERVERS` → `bootstrap.servers`, required), and `KAFKA_PROPERTIES_FILE` may name a
`key=value` file (variables win). `client.id` defaults to `kafka-lag-age-exporter`, suffixed
`-offsets`/`-watermarks`; give each shard its own. Rejected (exit 2): GSSAPI (Kerberos), turning off
TLS certificate or hostname verification, and properties the exporter sets itself: `group.id` (use
`MONITORING_GROUP_ID`), `enable.auto.commit` / `auto.commit.enable`, `enable.auto.offset.store`,
`isolation.level`, `auto.offset.reset`, `enable.partition.eof`. Any property whose name contains
`password`, `secret`, `key` (except `*.location`), `token` or `sasl.jaas.config` is redacted in logs and errors.

## Prometheus and probes
```yaml
scrape_configs:
  - job_name: kafka-lag-age-exporter
    scheme: https
    tls_config:
      cert_file: /path/to/client.crt
      key_file: /path/to/client.key
      ca_file: /path/to/ca.crt
    static_configs:
      - targets: ["exporter-host:9443"]   # a name or IP in the server certificate's SAN
```

`/metrics` needs TLS 1.2 or later and a client certificate signed by `METRICS_CLIENT_CA_FILE`;
verification cannot be turned off. Each listener allows 16 concurrent connections; a metrics TLS
handshake over 10 s and a probe connection idle for 5 s are closed; query strings are ignored when
matching paths; errors (404, malformed or unsupported requests) are a bare status line with no
body. Probes are plain HTTP on `PROBE_HOST:PROBE_PORT`, bodies only `ok` / `not ready`:

| Probe | `ok` when |
|---|---|
| `/healthz` (liveness) | Required threads alive with recent heartbeats; never fails because Kafka is down |
| `/readyz` (readiness) | Replay complete, last cycle not a complete failure, and finished within 2 × interval |

After every start the exporter replays `__consumer_offsets` (about 2 s at 50,000 group-partitions,
see [Scaling](#scaling-and-tuning)) before it is ready: follow it with `bootstrap_progress_ratio`,
`bootstrap_duration_seconds` and a log line every 30 s, and set readiness-probe delays to match.

## Metrics
Per key (labels `cluster`, `consumer_group`, `topic`, `partition`) and per group-topic (no
`partition`), all prefixed `kafka_lag_age_`:

| Series | Meaning |
|---|---|
| `offset_lag`, `topic_offset_lag` | Backlog in offsets: high watermark − committed offset |
| `seconds`, `topic_seconds` (`kafka_lag_age_seconds`, `kafka_lag_age_topic_seconds`) | Lag age: `0` when caught up; otherwise the time since the newest high watermark at or below the committed offset was last seen (a topic: its worst partition) |
| `capped`, `topic_capped` (`kafka_lag_age_capped`, `kafka_lag_age_topic_capped`) | 1 for an "at least" value: the history does not reach back far enough (after a restart or a recreated topic), or the value is clamped at `LAG_AGE_MAX_HISTORY_SECONDS` (a topic: if any partition is) |
| `state` | Value 1 with `state` = `ok`, `warmup`, `stale`, `unavailable` or `reset` |
| `offset_reset_total` (per group-topic) | Committed offset moved backwards, or ahead of the high watermark; once per partition and event |
| `committed_offset`, `high_watermark`, `pair_skew_seconds`, `committed_offset_age_seconds`, `watermark_age_seconds`, `offsets_valid_as_of_timestamp_seconds`, `watermark_observed_timestamp_seconds` | Only with `DIAGNOSTIC_METRICS_ENABLED=true` |

A missing value is never zero: `stale`, `unavailable` and `reset` (committed offset ahead of the
high watermark) publish neither backlog nor lag age; `warmup`, a lagging key on its partition's
first observation, publishes backlog only. A topic's lag age is published only when every partition
has one: alert per topic on `max by (cluster, consumer_group, topic)(kafka_lag_age_seconds)`, and on missing
values via `kafka_lag_age_state{state!="ok"}`. Lag age reads in steps of one interval: 0 when caught
up, about one (15 s) a few records behind a busy partition. Set alert thresholds well above it.
After a restart, caught-up keys read 0 at once; lagging keys are `warmup` for one cycle, then lower
bounds that grow as the history rebuilds, so threshold alerts fire late by up to the threshold. The
health gauge `offsets_topic_max_view_behind_seconds` sits near one interval while transactions on
`__consumer_offsets` stay open: alert only well above `MAX_PAIR_SKEW_SECONDS`, never on `> 0`.

Exporter health (`kafka_lag_age_exporter_`): `up`, `ready`, `bootstrap_complete`,
`bootstrap_progress_ratio`, `business_metrics_available`/`_stale`, `last_collection_outcome{outcome}`,
`collection_duration_seconds`, `collection_errors_total{error_class}` (`config`, `auth`, `connectivity`,
`offset_stream`, `watermark`, `calculation`, `metrics_endpoint`, and `internal`: an unexpected error;
see its ERROR line with traceback frames; any class may rise several times per cycle, even a
successful one), `watermark_deadline_exceeded_total`, `state_capacity_rejected_total`,
`watermark_history_entries`, `build_info` and more, each with a HELP line in `/metrics`.
Dashboard: [`deploy/grafana/`](deploy/grafana/README.md); alert rules: [`deploy/prometheus/`](deploy/prometheus/README.md).

## Scaling and tuning
Tested per instance with 1.0.0, before the lag-age history, on a local 3-broker CP 8.3 bench at
default settings; beyond this is untested, not forbidden.

| Measure | Tested up to | Result |
|---|---|---|
| Group-partitions (each group × each partition it commits for) | 50,000 | Replay ~2 s, scrape ~1.5 s, peak resident memory 260 – 370 MB |
| Unique topic-partitions those groups read | 12,500 | 0 of 16 cycles `partial` |
| (for comparison) unique topic-partitions | 50,000 | 18 of 76 cycles `partial`, fail-closed |

Plan about 512 MiB per instance at these limits; the watermark history adds about 5 KB per busy
unique topic-partition at the defaults (about 65 MB at 12,500), 13 KB at a 5 s interval (plan
768 MiB at 12,500), one or two for an idle one (`watermark_history_entries` counts them). The
unique topic-partition count usually binds first (ten groups reading one 100-partition topic count
100). Past a limit, shard: split by group (`GROUP_ALLOWLIST`) when groups read their own topics,
by topic (`TOPIC_ALLOWLIST`) when they share topics. Shards must not overlap, share `CLUSTER_NAME`,
and each needs its own `MONITORING_GROUP_ID` (one ACL prefix no application group uses, e.g.
`kafka-lag-age-exporter-shard-`, covers them all), `client.id`, ACLs and scrape target; group health
alerts by `instance`. Each shard still reads all of `__consumer_offsets`: a filter is not an access boundary.

| Setting (default) | Change it when | Measured |
|---|---|---|
| `MAX_GROUP_PARTITIONS` (50000) | An instance must hold more keys; `state_capacity_rejected_total` counts rejected commit records | Not above 50,000 |
| `MAX_WATERMARK_BATCHES_IN_FLIGHT` (8) | Rarely; shard first | 8 plus one retry: 50,000 topic-partitions went from 11 of 16 cycles `partial` to 18 of 76 |
| `WATERMARK_BATCH_SIZE` (5000) | Fewer, larger requests are wanted | 1,000 – 20,000 all met the deadline at 50,000 |
| `WATERMARK_REQUEST_TIMEOUT_MS` (3000) | Brokers answer slowly | 5,000 did not reduce `partial` cycles |
| `COLLECTION_INTERVAL_SECONDS` (15) | Not a fix for `partial` cycles; the deadline follows it | Untested above 15 s |
| `OFFSETS_CATCHUP_TIMEOUT_SECONDS` (3) | Very high commit rates | About 1 s used at ~9,000 commits/s |
| `KAFKA_METADATA_MAX_AGE_MS` (30000) | Rarely: higher means slower recovery after a leader move | At librdkafka's 15 min default, 9.5+ min of failures |
| `MAX_PAIR_SKEW_SECONDS` (30, i.e. max(30, 2 × interval)) | Keep ≥ 2 × interval when raising the interval | — |

## Troubleshooting
A degraded cycle logs one WARNING `collection degraded` (outcome, errors per class, a hint),
at most once a minute while unchanged, and INFO `collection recovered` when it clears.

| Symptom | Look at |
|---|---|
| Exit code 2 at start | The JSON error line names the setting or Kafka property |
| Exit code 1 at start | A listener could not bind or load its TLS files; the `listener could not start` line names the settings; the service manager retries |
| Not ready, `auth` errors | The ACLs in [Before you deploy](#before-you-deploy). A missing `Describe` on `MONITORING_GROUP_ID` fails every cycle until a restart after the fix; keys keep their normal `state` while every value is withheld |
| `unavailable` keys with `watermark` errors, still ready | The `Describe` ACL on those topics: Kafka then reports them unknown, so their keys may be removed after `STATE_GC_CYCLES` |
| `stale` keys with `calculation` errors | Pair skew above `MAX_PAIR_SKEW_SECONDS`: slow brokers, an overloaded exporter, or a transaction left open on `__consumer_offsets` (its keys stay `stale` until it ends; `offsets_topic_max_view_behind_seconds` shows for how long). One already open at start-up gives `stale` keys with no error class; the same gauge shows it |
| Many `stale` keys, `offset_stream` errors | Exporter CPU and network; `OFFSETS_CATCHUP_TIMEOUT_SECONDS` |
| `unavailable` keys, `connectivity` errors (includes timeouts) | Broker health; advertised listeners must resolve from the exporter (inside its container too); shard large instances |
| `watermark_deadline_exceeded_total` rising | Batch size and in-flight settings, or shard |
| Lag age marked "(at least)", dashed (`kafka_lag_age_capped 1`) | History does not reach back (after a restart or a recreated topic, or at `LAG_AGE_MAX_HISTORY_SECONDS`); the true age may be higher. After a restart they grow until it reaches back to when the group fell behind |
| `state_capacity_rejected_total` rising | Raise `MAX_GROUP_PARTITIONS` or shard (it counts commit records, so one busy group raises it fast) |
| Cycles overrunning (missed ticks) | Raise `COLLECTION_INTERVAL_SECONDS`; the watermark deadline follows it |
| High `offsets_topic_max_catchup_lag` that keeps falling | A `__consumer_offsets` partition is being replayed (e.g. after truncation): progress, not a stall |
| Scrape fails with a TLS error | Prometheus's client certificate must be signed by `METRICS_CLIENT_CA_FILE`, and the target name must be in the server certificate's SAN |

## Known limitations
- Committed offset is not records processed: infrequent committers show step-shaped progress.
- Backlog counts transaction markers and aborted records; a long open transaction holds
  `read_committed` consumers back, so lag age keeps growing meanwhile; an idle partition whose
  group stays just below the high watermark (e.g. at a final marker) reads like a stopped group.
- Partitions a group never committed for and share groups (KIP-932: no committed offsets) are not monitored.
- Down longer than `delete.retention.ms`, missed tombstones leave phantom keys until garbage collection or a restart.
- No high availability: each restart replays `__consumer_offsets` and loses the watermark history.
- Lag age reads high by up to the gap between watermark observations (one interval normally,
  longer after failed cycles); older values by one coarse step, and beyond the max history only "at least".
- OAUTHBEARER/OIDC passes through to librdkafka but has no integration test.
- Tested capacity per instance is in [Scaling and tuning](#scaling-and-tuning).

## Upgrading from 1.0.0
| 1.0.0 (Backlog Drain Exporter) | 2.0.0 (Kafka Lag Age Exporter) |
|---|---|
| Metrics `kafka_backlog_drain_*` | `kafka_lag_age_*`; series that repeated `lag_age_` drop it: `kafka_lag_age_seconds`, `_capped`, `_topic_seconds`, `_topic_capped`, `kafka_lag_age_exporter_max_history_seconds`. Update dashboards, alerts and recording rules |
| Default `MONITORING_GROUP_ID` `backlog-drain-exporter-<CLUSTER_NAME>`, `client.id` `backlog-drain-exporter` | `kafka-lag-age-exporter-<CLUSTER_NAME>`, `kafka-lag-age-exporter`: grant `Describe` on the new group before upgrading, or set `MONITORING_GROUP_ID` (and `KAFKA_CLIENT_ID`, if quotas use it) to the old value |
| Image, package, command, systemd unit and paths (`/opt/…`, `/etc/…`) `backlog-drain-exporter`; dashboard `backlog-drain.json`, uid `kafka-backlog-drain`, tag `backlog-drain` | `kafka-lag-age-exporter`; `lag-age.json`, uid `kafka-lag-age`, tag `lag-age` (re-import it; saved links change) |
| Kubernetes resources and Secrets `backlog-drain-exporter*`, ServiceMonitor `serverName` `backlog-drain-exporter` | `kafka-lag-age-exporter*`: recreate the Secrets, and reissue the server certificate with DNS SAN `kafka-lag-age-exporter` ([deploy/k8s](deploy/k8s/README.md)), or scrapes fail TLS |
| Looser setting checks; Kafka properties could turn off TLS verification | Rejected at start-up: non-finite numbers, ports outside 1–65535, metrics and probe listeners on the same address, reload interval below 1, request timeout not above 0, grace below 0, empty `MONITORING_GROUP_ID`, `LOG_LEVEL` not one of the five levels, and values that turn off certificate or hostname verification (`KAFKA_ENABLE_SSL_CERTIFICATE_VERIFICATION=false`, `KAFKA_SSL_ENDPOINT_IDENTIFICATION_ALGORITHM=none`) |
| Start-up errors | Configuration and rejected Kafka properties exit with code 2, which the systemd unit does not restart; listener start-up failures (bind, TLS file) exit 1 and are retried. Each logs one JSON line that names no value |
| No listener limits | 16 concurrent connections per listener, 10 s metrics TLS handshake, 5 s probe idle timeout, query strings ignored, bodiless error responses |
| `offsets_topic_records_processed_total` also counted partition-EOF and error events | Counts only `__consumer_offsets` records, so it reads lower |
| Unexpected errors in a cycle had no error class | `collection_errors_total` class `internal`: one ERROR line with traceback frames, never the message |
| Malformed offset-commit keys were not counted | They count in `decoder_errors_total` |
| During bootstrap, expected barrier timeouts counted as failed cycles | A bootstrap cycle reports `unknown` and does not raise `collection_failures_total`; a missing group Describe ACL, every watermark failing, or an internal error reports `failure` instead. `offset_stream` errors still count in `collection_errors_total`. `last_successful_collection_timestamp_seconds` appears only after a `success` or `partial` cycle; `bootstrap_progress_ratio` reads 0 until the first barrier answer and stays 1 once complete |
| Keys behind a transaction left open on `__consumer_offsets` could look fresh | They go `stale` once the view is older than `MAX_PAIR_SKEW_SECONDS`; new gauge `offsets_topic_max_view_behind_seconds` shows how far the view trails the log end |

## License
Copyright 2026 Arvind Rajagopal. Licensed under the Apache License, Version 2.0; see `LICENSE`.
Provided "as is", without warranties or conditions of any kind.
