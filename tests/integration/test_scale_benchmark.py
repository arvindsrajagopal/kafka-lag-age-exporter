"""Reduced-scale benchmark harness, parameterised over both scale profiles.

Seeds synthetic offset commits directly (no real consumer groups), drives the real
pipeline, and records bootstrap/watermark/memory/scrape numbers to `.bench/run.json`
for hand-copying into README.md (tests never modify tracked files). The full
scale matrix runs in envs/bench3; the seeding/pipeline machinery lives in scale_harness.py.
"""

from __future__ import annotations

import json
import os
import re
import time
from pathlib import Path
from typing import Any

import pytest
import scale_harness as harness
from confluent_kafka.admin import AdminClient
from conftest import bootstrap

from kafka_lag_age_exporter import __main__ as main_module
from kafka_lag_age_exporter import cycle

pytestmark = pytest.mark.integration

BENCH_DIR = Path(__file__).resolve().parents[2] / ".bench"
# The design scale (100,000) is the owner's release-gate run, not this harness's
# default; override via env for that run without touching the test.
GROUP_PARTITIONS = int(os.environ.get("BENCH_GROUP_PARTITIONS", "5000"))
BOOTSTRAP_DEADLINE_SECONDS = 120.0
WATERMARK_SETTLE_DEADLINE_SECONDS = 90.0
EXTRA_CYCLES_FOR_STEADY_STATE = 3


def _record_result(profile: str, result: dict[str, Any]) -> None:
    BENCH_DIR.mkdir(exist_ok=True)
    path = BENCH_DIR / "run.json"
    existing = json.loads(path.read_text()) if path.exists() else {}
    existing[profile] = result
    path.write_text(json.dumps(existing, indent=2, sort_keys=True))


def _attempt(admin: AdminClient, profile: str, ratio: int) -> None:
    topic_partition_count = GROUP_PARTITIONS // ratio
    prefix = harness.unique("bench")
    with harness.seeded_group_partitions(
        admin, bootstrap(), prefix, GROUP_PARTITIONS, topic_partition_count
    ) as seeded:
        group_ids = seeded.group_ids
        # Scoped to this run's own groups: the shared dev cluster accumulates other
        # suites' (and earlier attempts') groups whose topics are long gone, and without
        # this filter the watermark phase has to churn through all of that history too.
        group_allowlist = (re.compile(rf"^{re.escape(prefix)}-group-\d+$"),)
        # 5 s barrier budget (not the 3 s default): this reduced single-broker
        # profile predates the scale matrix, which runs at true defaults in envs/bench3.
        settings = harness.settings(
            group_allowlist=group_allowlist, offsets_catchup_timeout_seconds=5
        )
        with harness.running_pipeline(settings, bootstrap()) as ctx:
            started = time.monotonic()
            harness.run_until(ctx, lambda r: r.bootstrap_complete, BOOTSTRAP_DEADLINE_SECONDS)
            bootstrap_replay_seconds = time.monotonic() - started

            # The barrier (just proven) and the watermark phase are separate, best-effort
            # per-cycle phases: give the latter more cycles to settle before
            # treating a still-`unavailable` sample key as a real finding rather than noise.
            sample = (group_ids[0], group_ids[-1])

            def _sample_ready(r: cycle.CycleResult, _sample: tuple[str, str] = sample) -> bool:
                found = {k[0]: v for k, v in r.business.keys.items() if k[0] in _sample}
                return len(found) == len(_sample) and all(
                    v.raw_backlog is not None for v in found.values()
                )

            result = harness.run_until(ctx, _sample_ready, WATERMARK_SETTLE_DEADLINE_SECONDS)
            for group_id in sample:
                key = next(k for k in result.business.keys if k[0] == group_id)
                assert result.business.keys[key].raw_backlog == 0

            publisher = main_module.build_publisher(settings)
            for _ in range(EXTRA_CYCLES_FOR_STEADY_STATE):
                result = cycle.run_cycle(ctx)
                publisher.publish(result)

            phase = ctx.watermark_state.phase_duration
            watermark_phase_mean_ms = (phase.sum / phase.count * 1000) if phase.count else None
            scrape_seconds = harness.scrape_duration_seconds(ctx, publisher)

            _record_result(
                profile,
                {
                    "group_partitions": GROUP_PARTITIONS,
                    "topic_partitions": topic_partition_count,
                    "bootstrap_replay_seconds": round(bootstrap_replay_seconds, 3),
                    "watermark_phase_mean_ms": (
                        round(watermark_phase_mean_ms, 2) if watermark_phase_mean_ms else None
                    ),
                    "peak_rss_mb": round(harness.peak_rss_mb(), 1),
                    "scrape_seconds": round(scrape_seconds, 3),
                },
            )


@pytest.mark.timeout(300)
@pytest.mark.parametrize(
    ("profile", "ratio"),
    [("worst_case", 1), ("typical_mix", 4)],
    ids=["worst_case_1to1", "typical_mix_4to1"],
)
def test_scale_benchmark(admin: AdminClient, profile: str, ratio: int) -> None:
    """Bootstrap replay time, watermark-phase duration, peak memory, and
    scrape duration for both benchmark profiles at a reduced local scale."""
    _attempt(admin, profile, ratio)
