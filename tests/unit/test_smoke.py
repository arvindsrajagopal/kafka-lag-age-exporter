"""Smoke test: the package imports cleanly."""

from __future__ import annotations

from backlog_drain_exporter import __main__ as main_module


def test_entry_point_module_imports() -> None:
    assert callable(main_module.main)
    assert callable(main_module.serve)
