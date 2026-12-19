"""The inbox worker: a background thread that calls payments.process_pending_events and nothing else.

All the business rules are tested in test_inbox_service.py and test_process_event.py. Here we
test the LOOP: it runs, it keeps running after errors, it repeats at once after a full batch,
it does not spin when there is nothing to do, and it stops promptly.
Wiring into the app's startup is tested in step 10c.
"""
import time

import pytest

from helpers import event_state, make_event, make_poison_event, scalar
from app.config import settings
from app.services import holds, payments
from app.services.payments import InboxPass
from app.workers.inbox import InboxWorker


def wait_until(condition, timeout: float = 5.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if condition():
            return True
        time.sleep(0.02)
    return False


def unit_status(unit_id: int) -> str:
    return scalar("SELECT status FROM units WHERE id = :id", id=unit_id)


def paid_events(count: int) -> list[int]:
    """Real holds on units 1..count, each with a pending payment event. Returns the event ids."""
    event_ids = []
    for unit_id in range(1, count + 1):
        hold = holds.create_hold(unit_id, f"buyer-{unit_id}")
        event_ids.append(make_event(hold.id, event_id=f"evt-{unit_id}", payment_id=f"pay-{unit_id}"))
    return event_ids


@pytest.fixture
def workers():
    """Collects workers started by a test and always stops them, so no thread leaks."""
    started: list[InboxWorker] = []
    yield started
    for worker in started:
        worker.stop()


def start_worker(workers, interval: float = 0.05, batch_size: int = 100) -> InboxWorker:
    worker = InboxWorker(interval_seconds=interval, batch_size=batch_size)
    workers.append(worker)
    worker.start()
    return worker


# ---------- one pass ----------

def test_run_once_processes_pending_events_and_reports_the_pass():
    paid_events(3)

    result = InboxWorker(interval_seconds=1, batch_size=100).run_once()

    assert result == InboxPass(processed=3, failed=0, skipped=0)
    assert [unit_status(u) for u in (1, 2, 3)] == ["sold", "sold", "sold"]


def test_run_once_passes_the_batch_size_through_as_the_limit():
    paid_events(5)

    result = InboxWorker(interval_seconds=1, batch_size=2).run_once()

    assert result.processed == 2
    assert [unit_status(u) for u in range(1, 6)] == ["sold", "sold", "held", "held", "held"]


# ---------- the loop ----------

def test_the_background_thread_processes_events_as_they_appear(workers):
    worker = start_worker(workers)
    assert worker.is_running

    paid_events(1)  # arrives while the worker is already running

    assert wait_until(lambda: unit_status(1) == "sold"), "the worker never processed the event"


def test_stop_ends_the_thread_promptly_even_in_a_long_wait(workers):
    worker = start_worker(workers, interval=30.0)  # it would sleep 30 s between passes
    time.sleep(0.2)  # let it finish its first pass and go to sleep

    started = time.monotonic()
    worker.stop()

    assert time.monotonic() - started < 2.0, "stop() waited for the sleep to finish"
    assert not worker.is_running


def test_a_pass_that_raises_does_not_kill_the_loop(monkeypatch, workers):
    calls = []

    def flaky_pass(limit=None):
        calls.append(limit)
        if len(calls) == 1:
            raise RuntimeError("database hiccup")
        return InboxPass(0, 0, 0)

    monkeypatch.setattr(payments, "process_pending_events", flaky_pass)
    worker = start_worker(workers, interval=0.02, batch_size=7)

    assert wait_until(lambda: len(calls) >= 3), "the loop stopped after the first error"
    assert worker.is_running
    assert set(calls) == {7}  # the configured batch size is passed through


def test_a_full_batch_means_run_again_immediately_not_after_the_interval(workers):
    paid_events(5)
    # Batch of 2 and a 30 s interval: if it slept between passes, 5 events would take a minute.
    start_worker(workers, interval=30.0, batch_size=2)

    assert wait_until(lambda: all(unit_status(u) == "sold" for u in range(1, 6)), timeout=5.0)


def test_a_batch_of_failing_events_also_counts_as_full_and_ends_at_the_attempts_cap(monkeypatch, workers):
    monkeypatch.setattr(settings, "inbox_max_attempts", 3)
    poison_ids = [make_poison_event(f"poison-{n}") for n in range(2)]
    # Batch of 2, both fail: that is "a full batch", so it goes again at once (30 s interval).
    # It must still end: after 3 attempts each event is no longer picked.
    start_worker(workers, interval=30.0, batch_size=2)

    assert wait_until(lambda: all(event_state(e).attempts == 3 for e in poison_ids))
    time.sleep(0.3)
    assert [event_state(e).attempts for e in poison_ids] == [3, 3]  # and it stays 3


def test_an_idle_worker_does_not_spin(monkeypatch, workers):
    calls = []

    def empty_pass(limit=None):
        calls.append(limit)
        return InboxPass(0, 0, 0)

    monkeypatch.setattr(payments, "process_pending_events", empty_pass)
    start_worker(workers, interval=0.2)

    time.sleep(0.5)

    # About 3 passes in 0.5 s at a 0.2 s interval. A busy loop would make thousands.
    assert 1 <= len(calls) <= 6


def test_a_pass_that_only_skipped_events_waits_instead_of_spinning(monkeypatch, workers):
    calls = []

    def all_skipped(limit=None):
        calls.append(limit)
        return InboxPass(processed=0, failed=0, skipped=limit)  # every candidate was locked

    monkeypatch.setattr(payments, "process_pending_events", all_skipped)
    start_worker(workers, interval=0.2, batch_size=5)

    time.sleep(0.5)

    assert 1 <= len(calls) <= 6


def test_starting_twice_is_an_error(workers):
    worker = start_worker(workers)
    with pytest.raises(RuntimeError):
        worker.start()
