"""Monotonic + wall clock pairs, and duration histograms built on them."""

from __future__ import annotations

import time
from dataclasses import dataclass, field


@dataclass(frozen=True, slots=True)
class ClockReading:
    """A monotonic and wall-clock reading taken at the same instant."""

    monotonic: float
    wall: float


def now() -> ClockReading:
    """Return a paired monotonic/wall-clock reading."""
    return ClockReading(monotonic=time.monotonic(), wall=time.time())


HISTOGRAM_BUCKETS: tuple[float, ...] = (0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 7.5, 10, 15, 30, 60)


@dataclass
class DurationHistogram:
    """Duration histogram over the shared `HISTOGRAM_BUCKETS`; O(1) memory per observation."""

    counts: list[int] = field(default_factory=lambda: [0] * len(HISTOGRAM_BUCKETS))
    sum: float = 0.0
    count: int = 0

    def observe(self, seconds: float) -> None:
        self.sum += seconds
        self.count += 1
        for index, bound in enumerate(HISTOGRAM_BUCKETS):
            if seconds <= bound:
                self.counts[index] += 1

    def cumulative_buckets(self) -> list[tuple[str, int]]:
        """`(le, cumulative_count)` pairs, +Inf last, for `HistogramMetricFamily`."""
        buckets = [
            (str(bound), count) for bound, count in zip(HISTOGRAM_BUCKETS, self.counts, strict=True)
        ]
        buckets.append(("+Inf", self.count))
        return buckets
