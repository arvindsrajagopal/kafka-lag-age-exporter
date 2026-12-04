# Manual test lab

A local CP 8.3 cluster (3 KRaft brokers, mTLS on every listener, ACL authorizer on) with the
exporter as two shards, a controllable load generator, Prometheus and Grafana. You change the
load with `./lab` and watch the effect on the dashboard. Every `./lab` action adds an
annotation (tag `lab`).

The exporter runs sharded, as the README's "Scaling and tuning" section describes: `exporter-a` and
`exporter-b` share `CLUSTER_NAME=lab`, have disjoint `GROUP_ALLOWLIST`s and their own
`MONITORING_GROUP_ID` and `client.id` (one prefixed ACL, `kafka-lag-age-exporter-lab-`, covers
both groups). `analytics` (shard b) reads `orders`, like shard a's `orders-processor`.

| Shard | Groups | Group-partitions |
|---|---|---|
| a | orders-processor, payments-service, inventory-sync | 24 |
| b | clickstream, audit-archiver, analytics | 66 |

Everything binds to 127.0.0.1. Certificates are generated into `secrets/` (git-ignored) on
first start; `./lab reset` deletes them.

## Start and stop

```sh
dev/manual-lab/lab up      # or: make lab-up   (builds the image, waits for /readyz)
dev/manual-lab/lab help    # every command, with the expected dashboard effect
dev/manual-lab/lab clean   # wipe dashboard history before a test session (cluster keeps running)
dev/manual-lab/lab down    # or: make lab-down (deletes cluster data; keeps certificates)
```

| What | Where |
|---|---|
| Grafana | http://127.0.0.1:13000 (anonymous view; admin/admin to edit) |
| Prometheus | http://127.0.0.1:19090 |
| Exporter `/metrics` (mTLS) | shard a https://127.0.0.1:19443/metrics, shard b :19444 |
| Exporter probes | shard a http://127.0.0.1:18080/healthz, `/readyz`; shard b :18081 |
| Load control API | http://127.0.0.1:18099/status |
| Kafka from the host (mTLS) | localhost:29092, 29093, 29094 |

## Dashboards

- **Home: "Kafka consumer backlog and lag age"** is the dashboard users import, tuned to the
  lab's 5 s interval (healthy under 20 s) as `grafana/lag-age-lab.json`, mounted read-only
  (layout: `deploy/grafana/README.md`). Leave Exporter on "All" to see both shards; values are raw
  and closely match `./lab describe <group>`. Change it in `deploy/grafana/gen_dashboard.py`,
  never in the lab, then regenerate both copies: run the generator, and again with
  `--interval 5 > dev/manual-lab/grafana/lag-age-lab.json`.
- **"Lab load"** (lab only, from `dev/manual-lab/gen_dashboard.py`): the generator's produce and consume rates.

Both show every `./lab` action as a marker.

## Checking the shards and the dashboard

| Command | Checks |
|---|---|
| `./lab verify` | both shards ready; each reports exactly its allowlisted groups; no series from both; all 90 group-partitions covered; the Exporter dropdown lists both; every shipped-dashboard query runs, and those that must have data do; Grafana serves the tuned copy unmodified as home |
| `./lab verify shard-down` | stops shard b, checks the dashboard's Exporter panel reads Not ready and shard a still reports its groups, then restarts b and re-runs `verify` |

## Data set

`topics.txt` (topic, partitions, default records/s) and `groups.txt` (group, topics): 5 topics,
6 groups, 90 group-partitions. Edit them and run `./lab down && ./lab up` to change it.

Principals come from the certificate CN: `exporter` (only the ACLs in the README's "Before you deploy"),
`producer`, `consumer`, `admin` (super user), `prometheus` (scrape client).

## Scenarios to try

| Command | Expect on the dashboard |
|---|---|
| `./lab producer rate orders 1000` | lag rises on `orders` for groups slower than 1000/s |
| `./lab producer stop all` | lag stops growing; lag ages fall to 0 as groups catch up |
| `./lab consumer rate payments-service 50` | backlog builds and lag age climbs while the group falls further behind |
| `./lab consumer pause orders-processor` | lag age grows by about 5 s every cycle (the lab collects every 5 s): yellow after 20 s, red after an hour; state stays `ok` |
| `./lab consumer commits off inventory-sync` | same as paused: the committed offset stops moving, so lag age grows |
| `./lab consumer reset clickstream earliest` | lag jumps to the full topic size, lag age reads "at least" the exporter's history age, `offset_reset_total` +1 per rewound partition |
| `./lab producer burst clicks 200000` | lag spike, then drains |
| `./lab perf producer orders 100000 5000` | CP `kafka-producer-perf-test` load |
| `./lab broker stop 2` / `start 2` | partitions move leaders; possible brief stale keys |
| `./lab acl revoke exporter-offsets` / `restore` | authorization errors, exporter not ready; recovers after restore |
| `./lab exporter restart` | bootstrap replay; lagging groups then read growing lag ages marked "(at least)" (dashed on charts) |
| `./lab exporter stop b` / `start b` | Exporter panel reads Not ready (worst instance); shard a's groups keep reporting |
| `./lab scrape good` / `nocert` / `untrusted` | shard a's `/metrics`: 200 / handshake rejected / handshake rejected |
| `./lab certs rotate` | `/metrics` server certificate replaced; picked up within ~15 s |

`./lab status` shows the current rates, pause and commit settings of every producer and consumer.
`./lab describe <group>` shows Kafka's own committed offsets and lag for a group, to cross-check
what the dashboard reports.

## A/B soak and transactions

| Setting / command | Effect |
|---|---|
| `EXPORTER_IMAGE_A=<img> EXPORTER_IMAGE_B=<img> ./lab up` | each shard runs its own image (default `kafka-lag-age-exporter:dev`) |
| `LAB_SKIP_IMAGE=1 ./lab up` | skip rebuilding `:dev` from the working tree (the load generator still runs `:dev`, so it must exist) |
| `LAB_SAME_SHARD=1 ./lab up` | `exporter-b` monitors shard a's groups, so both see identical load (adds `docker-compose.same-shard.yml`; keep it set for every `./lab` command; `./lab verify` then fails by design) |
| `./lab txn <group> <hold_s> [count]` | inside the load generator (same mTLS client config, `admin` principal): back-to-back transactions that commit `<group>`'s current offsets, each held open `hold_s` with a 15 min transaction timeout; without `count`, runs until stopped |
| `./lab txn stop` | stops a running loop; its open transaction is aborted (Ctrl-C on `./lab txn` may not stop the loop in the container) |

A live group keeps committing during the hold, so a transaction can land slightly older offsets;
run `./lab consumer commits off <group>` first if that matters.

After changing exporter code, `make image && docker compose -f dev/manual-lab/docker-compose.yml
up -d exporter-a exporter-b` puts the new build into the running lab.
