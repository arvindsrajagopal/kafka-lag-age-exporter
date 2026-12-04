"""Controllable load for the manual lab: one producer thread per topic and one consumer per group
(from topics.txt / groups.txt), driven over a small HTTP API (see ./lab). Also exposes its own
produce/consume counters on /metrics so the dashboard can show load next to lag.
`loadgen.py txn <group> <hold_s> [count]` instead runs held-open offset-commit transactions."""

from __future__ import annotations

import json
import os
import random
import signal
import string
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

from confluent_kafka import Consumer, KafkaException, Producer, TopicPartition
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, generate_latest

BOOTSTRAP = os.environ["BOOTSTRAP"]
PRODUCED = Counter("lab_produced_records_total", "Records produced by the lab", ["topic"])
CONSUMED = Counter("lab_consumed_records_total", "Records processed by the lab", ["consumer_group"])
PRODUCE_RATE = Gauge("lab_producer_target_rate", "Target produce rate (records/s)", ["topic"])
CONSUME_RATE = Gauge(
    "lab_consumer_target_rate", "Target processing rate (records/s, -1 = unlimited)", ["consumer_group"]
)
CONSUMER_PAUSED = Gauge("lab_consumer_paused", "1 when the consumer is paused", ["consumer_group"])
COMMITS_ON = Gauge("lab_consumer_commits_enabled", "1 when the consumer commits", ["consumer_group"])


def client_config(principal: str) -> dict[str, str]:
    return {
        "bootstrap.servers": BOOTSTRAP,
        "security.protocol": "SSL",
        "ssl.ca.location": "/certs/ca.pem",
        "ssl.certificate.location": f"/certs/{principal}.pem",
        "ssl.key.location": f"/certs/{principal}-key.pem",
    }


def read_table(path: str) -> list[list[str]]:
    with open(path) as handle:
        return [line.split() for line in handle if line.strip() and not line.startswith("#")]


class ProducerWorker(threading.Thread):
    """Produces to one topic at a target rate; rate 0 means stopped."""

    def __init__(self, producer: Producer, topic: str, default_rate: float) -> None:
        super().__init__(daemon=True, name=f"producer-{topic}")
        self.producer, self.topic = producer, topic
        self.default_rate = default_rate
        self.rate = default_rate
        self.produced = 0
        self.last_error = ""
        self._keys = ["".join(random.choices(string.ascii_lowercase, k=8)) for _ in range(1000)]
        PRODUCE_RATE.labels(topic).set(self.rate)

    def set_rate(self, rate: float) -> None:
        self.rate = max(0.0, rate)
        PRODUCE_RATE.labels(self.topic).set(self.rate)

    def run(self) -> None:
        tick, carry = 0.1, 0.0
        while True:
            started = time.monotonic()
            carry += self.rate * tick
            count, carry = int(carry), carry - int(carry)
            for _ in range(count):
                payload = json.dumps({"ts": time.time(), "pad": "x" * 180}).encode()
                try:
                    self.producer.produce(self.topic, payload, key=random.choice(self._keys))
                except BufferError:
                    self.producer.poll(0.05)
                    continue
                except KafkaException as exc:
                    self.last_error = str(exc)[:200]
                    break
                self.produced += 1
                PRODUCED.labels(self.topic).inc()
            self.producer.poll(0)
            time.sleep(max(0.0, tick - (time.monotonic() - started)))


class ConsumerWorker(threading.Thread):
    """Consumes one group's topics. Controls: processing rate, pause/resume, commits on/off,
    reset to earliest/latest. Commands are applied inside this thread (the consumer is not
    shared across threads)."""

    def __init__(self, group: str, topics: list[str]) -> None:
        super().__init__(daemon=True, name=f"consumer-{group}")
        self.group, self.topics = group, topics
        self.rate: float | None = None  # None = unlimited
        self.paused = False
        self.commits = True
        self.processed = 0
        self.last_error = ""
        self._pending: list[tuple[str, Any]] = []
        self._lock = threading.Lock()
        self._refresh_gauges()

    def command(self, action: str, value: Any = None) -> None:
        with self._lock:
            self._pending.append((action, value))

    def _refresh_gauges(self) -> None:
        CONSUME_RATE.labels(self.group).set(-1 if self.rate is None else self.rate)
        CONSUMER_PAUSED.labels(self.group).set(1 if self.paused else 0)
        COMMITS_ON.labels(self.group).set(1 if self.commits else 0)

    def _halted(self) -> bool:
        """Paused, or rate 0: partitions are paused so no record is fetched and dropped."""
        return self.paused or self.rate == 0

    def _on_assign(self, consumer: Consumer, partitions: list[TopicPartition]) -> None:
        consumer.assign(partitions)
        if self._halted():
            consumer.pause(partitions)

    def _apply(self, consumer: Consumer, action: str, value: Any) -> None:
        assignment = consumer.assignment()
        was_halted = self._halted()
        if action == "rate":
            self.rate = None if value is None else max(0.0, float(value))
        elif action == "pause":
            self.paused = True
        elif action == "resume":
            self.paused = False
        elif action == "commits":
            self.commits = bool(value)
        elif action == "reset":
            targets = []
            for tp in assignment:
                low, high = consumer.get_watermark_offsets(tp, timeout=5, cached=False)
                targets.append(TopicPartition(tp.topic, tp.partition, low if value == "earliest" else high))
            if targets:
                consumer.commit(offsets=targets, asynchronous=False)
                for tp in targets:
                    consumer.seek(tp)
        if self._halted() and not was_halted:
            consumer.pause(assignment)
        elif was_halted and not self._halted():
            consumer.resume(assignment)
        self._refresh_gauges()

    def run(self) -> None:
        config = client_config("consumer") | {
            "group.id": self.group,
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
        }
        consumer = Consumer(config)
        consumer.subscribe(self.topics, on_assign=self._on_assign)
        last_commit = time.monotonic()
        uncommitted = False
        while True:
            with self._lock:
                pending, self._pending = self._pending, []
            for action, value in pending:
                try:
                    self._apply(consumer, action, value)
                except KafkaException as exc:
                    self.last_error = str(exc)[:200]
            if self._halted():
                consumer.poll(0.2)  # partitions are paused: keeps group membership, fetches nothing
                continue
            batch = 500 if self.rate is None else max(1, min(500, int(self.rate * 0.2)))
            started = time.monotonic()
            messages = [m for m in consumer.consume(num_messages=batch, timeout=0.2) if not m.error()]
            if messages:
                self.processed += len(messages)
                CONSUMED.labels(self.group).inc(len(messages))
                uncommitted = True
                if self.rate is not None:
                    time.sleep(max(0.0, len(messages) / self.rate - (time.monotonic() - started)))
            if self.commits and uncommitted and time.monotonic() - last_commit >= 1.0:
                try:
                    consumer.commit(asynchronous=True)
                    uncommitted = False
                except KafkaException as exc:
                    self.last_error = str(exc)[:200]
                last_commit = time.monotonic()


PRODUCERS: dict[str, ProducerWorker] = {}
CONSUMERS: dict[str, ConsumerWorker] = {}


def targets(table: dict[str, Any], name: str) -> list[Any]:
    if name == "all":
        return list(table.values())
    if name not in table:
        raise KeyError(f"unknown '{name}'; choose from: all, {', '.join(sorted(table))}")
    return [table[name]]


def handle(command: dict[str, Any]) -> str:
    kind, action, name = command["kind"], command["action"], command.get("target", "all")
    value = command.get("value")
    if kind == "producer":
        for worker in targets(PRODUCERS, name):
            if action == "rate":
                worker.set_rate(float(value))
            elif action == "stop":
                worker.set_rate(0)
            elif action == "start":
                worker.set_rate(worker.default_rate)
            else:
                raise ValueError(f"unknown producer action '{action}'")
    elif kind == "consumer":
        for worker in targets(CONSUMERS, name):
            if action == "rate":
                worker.command("rate", None if value in (None, "max") else float(value))
            elif action in ("pause", "resume"):
                worker.command(action)
            elif action == "commits":
                worker.command("commits", value == "on")
            elif action == "reset":
                worker.command("reset", value)
            else:
                raise ValueError(f"unknown consumer action '{action}'")
    else:
        raise ValueError(f"unknown kind '{kind}'")
    return "ok"


def status() -> dict[str, Any]:
    return {
        "producers": {
            t: {"rate_per_s": w.rate, "produced": w.produced, "last_error": w.last_error}
            for t, w in sorted(PRODUCERS.items())
        },
        "consumers": {
            g: {
                "topics": w.topics,
                "rate_per_s": "max" if w.rate is None else w.rate,
                "paused": w.paused,
                "commits": w.commits,
                "processed": w.processed,
                "last_error": w.last_error,
            }
            for g, w in sorted(CONSUMERS.items())
        },
    }


class Handler(BaseHTTPRequestHandler):
    def _send(self, code: int, body: bytes, content_type: str = "application/json") -> None:
        self.send_response(code)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self) -> None:
        if self.path == "/metrics":
            self._send(200, generate_latest(), CONTENT_TYPE_LATEST)
        elif self.path == "/status":
            self._send(200, json.dumps(status(), indent=2).encode())
        else:
            self._send(404, b'{"error": "not found"}')

    def do_POST(self) -> None:
        if self.path != "/control":
            self._send(404, b'{"error": "not found"}')
            return
        try:
            length = int(self.headers.get("Content-Length", "0"))
            result = handle(json.loads(self.rfile.read(length)))
            self._send(200, json.dumps({"result": result}).encode())
        except (KeyError, ValueError) as exc:
            self._send(400, json.dumps({"error": str(exc)}).encode())

    def log_message(self, log_format: str, *args: object) -> None:
        pass


TXN_ARGV = "loadgen.py\0txn\0"


def txn_offsets(consumer: Consumer, group: str) -> list[TopicPartition]:
    """The group's committed offsets on its lab topics (first topic in topics.txt if not in
    groups.txt); a partition with no commit gets its current end offset."""
    groups = {name: topics.split(",") for name, topics in read_table("/lab/groups.txt")}
    topics = groups.get(group) or [read_table("/lab/topics.txt")[0][0]]
    metadata = consumer.list_topics(timeout=10)
    partitions = [TopicPartition(t, p) for t in topics for p in metadata.topics[t].partitions]
    offsets = []
    for tp in consumer.committed(partitions, timeout=10):
        if tp.offset < 0:
            tp.offset = consumer.get_watermark_offsets(tp, timeout=10, cached=False)[1]
        offsets.append(tp)
    return offsets


def run_transactions(group: str, hold: float, count: int | None) -> None:
    """Back-to-back transactions that only commit offsets for `group`, each held open for `hold`
    seconds; aborts the open one cleanly on SIGTERM/SIGINT."""

    def stop(_signum: int, _frame: object) -> None:
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, stop)
    # admin (super user): transactional ids and group commits need no extra lab ACLs.
    consumer = Consumer(client_config("admin") | {"group.id": group, "enable.auto.commit": False})
    producer = Producer(
        client_config("admin")
        | {"transactional.id": f"lab-txn-{group}", "transaction.timeout.ms": 900000}
    )
    producer.init_transactions(30)
    done, open_txn = 0, False
    try:
        while count is None or done < count:
            producer.begin_transaction()
            open_txn = True
            offsets = txn_offsets(consumer, group)
            producer.send_offsets_to_transaction(offsets, consumer.consumer_group_metadata(), 30)
            time.sleep(hold)
            producer.commit_transaction(30)
            open_txn = False
            done += 1
            print(f"txn {done}: {group}, {len(offsets)} partitions, held {hold}s, committed", flush=True)
    except KeyboardInterrupt:
        if open_txn:
            try:
                producer.abort_transaction(30)
                print("txn: open transaction aborted", flush=True)
            except KafkaException as exc:  # a stop right after commit: nothing left to abort
                print(f"txn: abort skipped ({str(exc)[:120]})", flush=True)
    finally:
        consumer.close()
    print(f"txn: {done} transactions committed for {group}", flush=True)


def stop_transactions() -> None:
    stopped = 0
    for pid in filter(str.isdigit, os.listdir("/proc")):
        try:
            with open(f"/proc/{pid}/cmdline") as handle:
                running = TXN_ARGV in handle.read()
        except OSError:
            continue
        if running and int(pid) != os.getpid():
            os.kill(int(pid), signal.SIGTERM)
            stopped += 1
    print(f"txn: stopped {stopped} running transaction loop(s)")


def main() -> None:
    if sys.argv[1:2] == ["txn"]:
        group, hold, *count = sys.argv[2:]
        run_transactions(group, float(hold), int(count[0]) if count else None)
        return
    if sys.argv[1:] == ["txn-stop"]:
        stop_transactions()
        return
    producer = Producer(client_config("producer") | {"linger.ms": 20})
    for topic, _partitions, rate in read_table("/lab/topics.txt"):
        PRODUCERS[topic] = ProducerWorker(producer, topic, float(rate))
    for group, topics in read_table("/lab/groups.txt"):
        CONSUMERS[group] = ConsumerWorker(group, topics.split(","))
    for worker in [*PRODUCERS.values(), *CONSUMERS.values()]:
        worker.start()
    print(f"loadgen: {len(PRODUCERS)} producers, {len(CONSUMERS)} consumers; control API on :8099")
    ThreadingHTTPServer(("0.0.0.0", 8099), Handler).serve_forever()


if __name__ == "__main__":
    main()
