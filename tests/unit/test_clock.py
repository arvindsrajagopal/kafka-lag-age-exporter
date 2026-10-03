"""Unit tests for clock.py."""

from __future__ import annotations

from unittest.mock import patch

from backlog_drain_exporter.clock import now


def test_now_pairs_monotonic_and_wall_readings() -> None:
    with (
        patch("backlog_drain_exporter.clock.time.monotonic", return_value=123.5),
        patch("backlog_drain_exporter.clock.time.time", return_value=999.0),
    ):
        reading = now()

    assert reading.monotonic == 123.5
    assert reading.wall == 999.0


def test_duration_between_readings_uses_monotonic_not_wall() -> None:
    monotonic_values = iter([10.0, 12.5])
    with (
        patch(
            "backlog_drain_exporter.clock.time.monotonic",
            side_effect=lambda: next(monotonic_values),
        ),
        patch("backlog_drain_exporter.clock.time.time", return_value=0.0),
    ):
        start = now()
        end = now()

    assert end.monotonic - start.monotonic == 2.5
