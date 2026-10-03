# How the exporter works

What happens inside one exporter process, with each setting shown where it acts. Every setting,
its rule, and what to tune for which symptom: [README.md](../README.md#configuration).

## In one minute
Consumer groups record progress by *committing* offsets. The exporter reads those commits from
Kafka's internal `__consumer_offsets` topic, asks the brokers how far each partition has been
written (its *high watermark*), and publishes two numbers per group and partition:

- **backlog** = high watermark − committed offset;
- **drain time** = backlog ÷ the offsets the group committed per second over the last 60 s.

**Example.** Committed offset 98,800, high watermark 100,000: backlog 1,200. The group committed
2,400 offsets in the last 60 s, 40 per second, so drain time is 1,200 ÷ 40 = 30 s. Had it
committed nothing while backlog remained, drain time would be `+Inf` (stopped). When the exporter
cannot trust a number, it leaves the number out rather than guess.

**Terms used below.** A *key* is one consumer group on one topic partition. A partition's *high
watermark* is the offset one past its last written record. The *barrier* is the check, at the
start of every cycle, that the exporter has read every commit made up to that moment, so the
committed offsets it uses are current.

## 1. The big picture
Two threads work at the same time. The offsets-stream thread reads commits all the time. The
cycle-scheduler thread runs one *collection cycle* every `COLLECTION_INTERVAL_SECONDS` (15):
steps 1 to 4 below, in order. Prometheus can scrape at any moment and always gets one whole
snapshot, never a half-built one (failed cycles: section 5). Read the diagram top to bottom; the
dotted box marked `par` holds the two activities that run in parallel.

```mermaid
%%{init: {"sequence": {"mirrorActors": false}}}%%
sequenceDiagram
  participant BR as Kafka brokers
  participant OS as offsets-stream thread
  participant ST as in-memory state
  participant SC as cycle-scheduler thread
  participant ME as /metrics listener
  participant PR as Prometheus
  par All the time
    BR->>OS: New commits, read from __consumer_offsets
    OS->>ST: Store the latest committed offset of each key
  and Every 15 s, one collection cycle
    SC->>BR: 1. Where does each __consumer_offsets partition end right now?
    BR-->>SC: Start and end of each partition
    SC->>ST: Wait until stored up to there, then record one sample per key
    SC->>BR: 2. What is each partition's high watermark?
    BR-->>SC: High watermarks
    Note over SC: 3. For each key<br/>backlog = high watermark − committed offset sampled in step 1<br/>rate = rise in committed offset ÷ seconds, against the newest sample at least 60 s older<br/>drain time = backlog ÷ rate, 0 if backlog is 0, +Inf if there is backlog but the rate is 0
    SC->>ME: 4. Publish the new snapshot, replacing the old one whole
  end
  PR->>ME: Scrape at any time, gets the latest published snapshot
```

- Only the offsets-stream thread reads `__consumer_offsets` records; only the cycle-scheduler
  thread calls `list_offsets()`, the one AdminClient method the exporter uses. Neither commits.
- Step 3 also decides each key's state and each group-topic aggregate (section 4). When a value
  cannot be trusted it is left out, never published as 0.
- `/metrics` needs mTLS (port 9443). `/healthz` and `/readyz` (plain HTTP, port 8080) report
  liveness and readiness (section 3). Group and topic filters drop keys before they are stored.

## 2. One collection cycle

| Step | What happens | Time limit (default) | If the limit is hit |
|---|---|---|---|
| 1. Catch up (the barrier) | Two batched `list_offsets()` calls find where each `__consumer_offsets` partition starts and ends; the scheduler waits until every commit up to that end is stored, then records one sample per key | `OFFSETS_CATCHUP_TIMEOUT_SECONDS` (3) | Keys on any `__consumer_offsets` partition whose query failed or that has not caught up are `stale` this cycle |
| 2. High watermarks | Each topic-partition with a key that passed step 1 is asked once (shared across groups), in batches of `WATERMARK_BATCH_SIZE` (5000), up to `MAX_WATERMARK_BATCHES_IN_FLIGHT` (8) at once; partitions that time out after `WATERMARK_REQUEST_TIMEOUT_MS` (3000) are re-sent once if a whole timeout still fits | `WATERMARK_COLLECTION_DEADLINE_SECONDS` (7.5, half the interval) | Partitions without a valid answer make their keys `unavailable`; later answers are ignored |
| 3. Calculate | Backlog, rate, drain time and state for every key, then each group's per-topic aggregate | None: no Kafka calls | — |
| 4. Publish | The new snapshot replaces the old one in a single step | None | — |

- **Worst case.** Steps 1 and 2 end within 3 + 7.5 = 10.5 s. A request still unanswered at the
  deadline can keep running inside the Kafka client for up to the 3 s request timeout, so the
  three limits must add up to less than the interval: 3 + 7.5 + 3 = 13.5 < 15. Then leftover
  requests always expire before the next cycle starts. Start-up rejects settings that break this;
  at the other defaults the interval must be above 12 s.
- **Normal case.** In the scale tests step 1 took about 1 s at ~9,000 commits/s, and at 12,500
  topic-partitions none of 16 cycles was `partial`, so a cycle usually ends far sooner.
- **Overrun.** If a cycle is still running when the next is due, that tick is skipped; cycles never
  overlap.
- **Leader moves.** The AdminClient's metadata expires after `KAFKA_METADATA_MAX_AGE_MS` (30000)
  instead of up to 15 minutes, so both Kafka steps recover within about two cycles of a leader move.

## 3. Start-up, readiness and health
1. Invalid configuration: one JSON error line naming the setting, exit code 2.
2. The listeners start; `/readyz` answers `not ready`.
3. Every `__consumer_offsets` partition is assigned from the beginning (if Kafka is unreachable,
   this is retried every interval; the process never exits for it) and replayed. Cycles run but
   publish no business values until every partition has passed the barrier once.
4. Keys start in `warmup`: backlog is published at once, drain time once 60 s of history exists.

**Ready** means bootstrap is complete, the last cycle was not a complete failure, and it finished
within 2 × `COLLECTION_INTERVAL_SECONDS`. **Healthy** means the offsets-stream thread, the
cycle-scheduler thread and the metrics listener each beat within `max(60 s, 3 × interval)`;
Kafka being down never fails `/healthz`. A restart loses every 60 s baseline.

## 4. Per-partition states
Each key gets one state per cycle (`kafka_backlog_drain_state`); the first condition that holds
wins:

| Order | Condition | State | Published |
|---|---|---|---|
| 1 | Barrier failed for its partition, its last commit could not be decoded, or it appeared after this cycle's barrier | `stale` | nothing |
| 2 | No high watermark this cycle | `unavailable` | nothing |
| 3 | Committed offset and high watermark observed more than `MAX_PAIR_SKEW_SECONDS` apart | `stale` | nothing |
| 4 | Committed offset ahead of the high watermark | `reset` | nothing |
| 5 | A 60 s rate is known | `ok` | backlog and drain time |
| 6 | Offset moved backwards, or a reset still waiting for its new baseline | `reset` | backlog; drain time `0` when backlog is 0 |
| 7 | Otherwise (not enough history yet) | `warmup` | backlog; drain time `0` when backlog is 0 |

- `stale` and `unavailable` keep the key's history, so the next good cycle continues where it left
  off. Each reset event is counted once in `offset_reset_total`.
- A group's topic drain time is its worst partition: `+Inf` if any partition is `+Inf`, otherwise
  missing if any partition is missing.
- A key is removed on a tombstone, or after `STATE_GC_CYCLES` (20) "unknown topic" answers with no
  valid answer between them. At `MAX_GROUP_PARTITIONS`, new keys are rejected, never evicting
  existing ones; `state_capacity_rejected_total` counts the rejected commit records.

## 5. When a cycle fails

| Outcome | When | Published |
|---|---|---|
| `success` | Every barrier partition caught up and every watermark was answered | The new snapshot |
| `partial` | Some partitions or watermarks failed, or the deadline cut step 2 short | The new snapshot; affected keys `stale` or `unavailable` |
| `failure` | The barrier failed everywhere, no watermark was answered, `MONITORING_GROUP_ID` lacks its `Describe` ACL (until a restart), or an internal error | See below |

On `failure` with `FAIL_CLOSED=true` (the default), no backlog, drain-time or diagnostic values
are published; the state series stays (every key `stale` after an internal error; on the
`MONITORING_GROUP_ID` ACL failure keys keep their normal states). With
`FAIL_CLOSED=false` the last good snapshot is served, marked by `business_metrics_stale` = 1, for
up to `SNAPSHOT_GRACE_SECONDS` (checked once per cycle), then it behaves as fail-closed. Either way
`/readyz` reports not ready.
