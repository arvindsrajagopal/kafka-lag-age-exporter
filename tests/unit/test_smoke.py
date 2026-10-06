"""Smoke test: the package imports cleanly."""

from __future__ import annotations

from kafka_lag_age_exporter import __main__ as main_module


def test_entry_point_module_imports() -> None:
    assert callable(main_module.main)
    assert callable(main_module.serve)
