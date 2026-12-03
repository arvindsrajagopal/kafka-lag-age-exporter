"""Unit tests for the shutdown budget split between the scheduler and poll threads."""

from __future__ import annotations

import inspect
import logging
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager

import pytest

from kafka_lag_age_exporter import __main__ as main_module

_TIMEOUT = 1.0
_RESERVE = 0.2
_TOLERANCE = 0.15


_SKIPPED_CLOSE = "poll thread did not stop in time; consumer close skipped"


class _Consumer:
    def __init__(self) -> None:
        self.close_calls = 0

    @property
    def closed(self) -> bool:
        return self.close_calls > 0

    def close(self) -> None:
        self.close_calls += 1


class _Listener:
    def __init__(self) -> None:
        self.stopped = False

    def stop(self) -> None:
        self.stopped = True


@contextmanager
def _thread(target_event: threading.Event, delay: float = 0.0) -> Iterator[threading.Thread]:
    """A thread that exits `delay` seconds after `target_event` is set; released on exit."""
    release = threading.Event()

    def run() -> None:
        # The exit path sets `release` before `target_event`, so this wait always wakes and the
        # delay is then skipped.
        target_event.wait()
        if not release.is_set():
            release.wait(delay)

    thread = threading.Thread(target=run)
    thread.start()
    try:
        yield thread
    finally:
        release.set()
        target_event.set()
        thread.join()


def _shutdown(
    stop: threading.Event,
    poll_stop: threading.Event,
    scheduler: threading.Thread,
    poll: threading.Thread,
    consumer: _Consumer,
    listeners: tuple[_Listener, _Listener] | None = None,
) -> float:
    started = time.monotonic()
    metrics, probe = listeners if listeners is not None else (None, None)
    result = main_module.shutdown(  # type: ignore[func-returns-value]
        stop=stop,
        handles=main_module.ServeHandles(
            scheduler_thread=scheduler,
            poll_stop=poll_stop,
            poll_thread=poll,
            probe_server=probe,  # type: ignore[arg-type]
            metrics_server=metrics,  # type: ignore[arg-type]
        ),
        consumer=consumer,  # type: ignore[arg-type]
        timeout_seconds=_TIMEOUT,
        poll_reserve_seconds=_RESERVE,
    )
    # serve() returns its fixed exit code after shutdown, so shutdown has nothing to report.
    assert result is None
    return time.monotonic() - started


def _skipped_close_warnings(caplog: pytest.LogCaptureFixture) -> list[logging.LogRecord]:
    return [
        r for r in caplog.records if r.levelno == logging.WARNING and r.message == _SKIPPED_CLOSE
    ]


def test_stuck_cycle_leaves_the_reserve_for_the_poll_thread() -> None:
    stop, poll_stop, never = threading.Event(), threading.Event(), threading.Event()
    consumer = _Consumer()
    with _thread(never) as scheduler, _thread(poll_stop, delay=_RESERVE / 2) as poll:
        elapsed = _shutdown(stop, poll_stop, scheduler, poll, consumer)
        assert not poll.is_alive()
        assert scheduler.is_alive()
    assert stop.is_set() and poll_stop.is_set() and consumer.closed
    assert _TIMEOUT - _RESERVE - _TOLERANCE <= elapsed <= _TIMEOUT + _TOLERANCE


def test_both_threads_stuck_stay_within_one_total_deadline() -> None:
    stop, poll_stop, never = threading.Event(), threading.Event(), threading.Event()
    consumer = _Consumer()
    with _thread(never) as scheduler, _thread(never) as poll:
        elapsed = _shutdown(stop, poll_stop, scheduler, poll, consumer)
    assert not consumer.closed
    assert _TIMEOUT - _TOLERANCE <= elapsed <= _TIMEOUT + _TOLERANCE


def test_stuck_poll_thread_skips_close_warns_once_and_still_stops_listeners(
    caplog: pytest.LogCaptureFixture,
) -> None:
    stop, poll_stop, never = threading.Event(), threading.Event(), threading.Event()
    consumer, listeners = _Consumer(), (_Listener(), _Listener())
    caplog.set_level(logging.INFO, logger=main_module.__name__)
    with _thread(stop) as scheduler, _thread(never) as poll:
        elapsed = _shutdown(stop, poll_stop, scheduler, poll, consumer, listeners)
        assert poll.is_alive()
    assert consumer.close_calls == 0
    assert len(_skipped_close_warnings(caplog)) == 1
    assert all(listener.stopped for listener in listeners)
    assert any(r.message == "shutdown complete" for r in caplog.records)
    assert elapsed <= _TIMEOUT + _TOLERANCE


def test_exited_poll_thread_closes_the_consumer_once_without_warning(
    caplog: pytest.LogCaptureFixture,
) -> None:
    stop, poll_stop = threading.Event(), threading.Event()
    consumer, listeners = _Consumer(), (_Listener(), _Listener())
    caplog.set_level(logging.INFO, logger=main_module.__name__)
    with _thread(stop) as scheduler, _thread(poll_stop) as poll:
        _shutdown(stop, poll_stop, scheduler, poll, consumer, listeners)
    assert consumer.close_calls == 1
    assert _skipped_close_warnings(caplog) == []
    assert all(listener.stopped for listener in listeners)


def test_quick_cycle_lets_the_poll_thread_use_the_remaining_budget() -> None:
    stop, poll_stop = threading.Event(), threading.Event()
    poll_delay = _TIMEOUT - _RESERVE / 2  # longer than the reserve, within the total
    with _thread(stop) as scheduler, _thread(poll_stop, delay=poll_delay) as poll:
        elapsed = _shutdown(stop, poll_stop, scheduler, poll, _Consumer())
        assert not scheduler.is_alive()
        assert not poll.is_alive()
    assert elapsed <= _TIMEOUT + _TOLERANCE


def test_defaults_are_ten_seconds_total_with_two_reserved_for_the_poll_thread() -> None:
    params = inspect.signature(main_module.shutdown).parameters
    assert params["timeout_seconds"].default == 10.0
    assert params["poll_reserve_seconds"].default == 2.0
