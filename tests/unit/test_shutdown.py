"""Unit tests for the shutdown budget split between the scheduler and poll threads."""

from __future__ import annotations

import inspect
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager

from kafka_lag_age_exporter import __main__ as main_module

_TIMEOUT = 1.0
_RESERVE = 0.2
_TOLERANCE = 0.15


class _Consumer:
    def __init__(self) -> None:
        self.closed = False

    def close(self) -> None:
        self.closed = True


@contextmanager
def _thread(target_event: threading.Event, delay: float = 0.0) -> Iterator[threading.Thread]:
    """A thread that exits `delay` seconds after `target_event` is set; released on exit."""
    release = threading.Event()

    def run() -> None:
        while not (target_event.wait(0.01) or release.is_set()):
            pass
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
) -> float:
    started = time.monotonic()
    main_module.shutdown(
        stop=stop,
        handles=main_module.ServeHandles(
            scheduler_thread=scheduler, poll_stop=poll_stop, poll_thread=poll
        ),
        consumer=consumer,  # type: ignore[arg-type]
        timeout_seconds=_TIMEOUT,
        poll_reserve_seconds=_RESERVE,
    )
    return time.monotonic() - started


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
    assert consumer.closed
    assert _TIMEOUT - _TOLERANCE <= elapsed <= _TIMEOUT + _TOLERANCE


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
