"""Working through the inbox: process_pending_events and drain_inbox.

process_event (the decision table) is tested in test_process_event.py. Here we test what
surrounds it: failures are recorded and given up on, one bad event never blocks the
queue, a locked event is skipped instead of waited for, concurrent workers never apply an
event twice, and the drain terminates.
"""
import logging
import threading
import time
from concurrent.futures import ThreadPoolExecutor

import pytest
from sqlalchemy import text

from app.config import settings
from app.database import engine
from app.services import holds, payments
from helpers import all_rows, event_state, make_event, make_poison_event, scalar


@pytest.fixture
def max_attempts(monkeypatch):
    monkeypatch.setattr(settings, "inbox_max_attempts", 3)
    return 3


def run_with_timeout(fn, *args, seconds: float = 5.0):
    """Call fn in a thread and fail the test (instead of hanging it) if it does not return.
    Used where a regression would mean waiting on a lock, or looping, forever."""
    box = {}

    def target():
        try:
            box["value"] = fn(*args)
        except BaseException as error:  # noqa: BLE001 - re-raised in the test thread below
            box["error"] = error

    thread = threading.Thread(target=target, daemon=True)
    thread.start()
    thread.join(seconds)
    if thread.is_alive():
        pytest.fail(f"{getattr(fn, "__name__", "the call")} did not return within {seconds} s (blocked or looping)")
    if "error" in box:
        raise box["error"]
    return box["value"]


def paid_events(count: int) -> list[int]:
    """`count` real holds (units 1..count), each with its own payment event."""
    event_ids = []
    for unit in range(1, count + 1):
        hold = holds.create_hold(unit, f"buyer-{unit}")
        event_ids.append(make_event(hold.id, event_id=f"evt-{unit}", payment_id=f"pay-{unit}"))
    return event_ids


# ---------- failures are recorded, not hidden ----------

def test_a_failing_event_records_the_attempt_and_the_error_and_stays_pending(max_attempts):
    event_id = make_poison_event()

    result = payments.process_pending_events(10)

    assert (result.processed, result.failed, result.skipped) == (0, 1, 0)
    state = event_state(event_id)
    assert (state.processed_at, state.attempts) == (None, 1)
    assert state.last_error.startswith("EventNotProcessable:")


def test_an_unexpected_error_is_recorded_the_same_way(monkeypatch, max_attempts):
    event_id = make_poison_event()

    def boom(*args, **kwargs):
        raise ValueError("boom")

    monkeypatch.setattr(payments, "process_event", boom)

    payments.process_pending_events(10)

    assert event_state(event_id).last_error == "ValueError: boom"


def test_each_failed_pass_adds_one_attempt(max_attempts):
    event_id = make_poison_event()

    for _ in range(2):
        payments.process_pending_events(10)

    assert event_state(event_id).attempts == 2


def test_after_the_last_attempt_the_event_is_given_up_on_but_kept_and_reported_once(max_attempts, caplog):
    event_id = make_poison_event()

    with caplog.at_level(logging.ERROR, logger="app.services.payments"):
        passes = [payments.process_pending_events(10) for _ in range(5)]

    assert [p.failed for p in passes] == [1, 1, 1, 0, 0]  # attempts 4 and 5 never happen
    state = event_state(event_id)
    assert (state.processed_at, state.attempts) == (None, 3)  # still pending, visibly failed
    assert state.last_error
    assert len([r for r in caplog.records if "giving up" in r.getMessage()]) == 1


def test_a_poison_event_does_not_block_the_events_behind_it(max_attempts):
    poison = make_poison_event()  # the oldest event, and it can never succeed
    good = paid_events(2)

    result = payments.process_pending_events(10)

    assert (result.processed, result.failed) == (2, 1)
    assert all(event_state(e).processed_at is not None for e in good)
    assert event_state(poison).processed_at is None
    assert scalar("SELECT count(*) FROM units WHERE status = 'sold'") == 2


def test_recording_a_failure_never_touches_an_event_that_was_already_processed():
    (event_id,) = paid_events(1)
    payments.process_event(event_id)

    assert payments.record_event_failure(event_id, RuntimeError("late")) is None

    assert event_state(event_id).attempts == 0


def test_the_error_text_is_cut_and_cleaned_so_it_can_always_be_stored():
    event_id = make_poison_event()

    payments.record_event_failure(event_id, RuntimeError("x" * 5000 + "\x00"))

    last_error = event_state(event_id).last_error
    assert len(last_error) == 1000 and "\x00" not in last_error


def test_a_failure_that_cannot_be_recorded_is_not_swallowed(monkeypatch):
    make_poison_event()

    def cannot_record(event_id, error):
        raise RuntimeError("database gone")

    monkeypatch.setattr(payments, "record_event_failure", cannot_record)

    with pytest.raises(RuntimeError, match="database gone"):
        payments.process_pending_events(10)


# ---------- order and size of a pass ----------

def test_events_are_processed_oldest_first_and_the_limit_is_respected():
    event_ids = paid_events(5)

    result = payments.process_pending_events(2)

    assert result.processed == 2
    done = [event_state(e).processed_at is not None for e in event_ids]
    assert done == [True, True, False, False, False]
    assert event_state(event_ids[0]).processed_at <= event_state(event_ids[1]).processed_at


def test_a_pass_with_nothing_pending_does_nothing():
    result = payments.process_pending_events(10)

    assert (result.processed, result.failed, result.skipped) == (0, 0, 0)


# ---------- SKIP LOCKED ----------

def test_an_event_someone_else_is_processing_is_skipped_not_waited_for():
    (event_id,) = paid_events(1)

    with engine.connect() as other, other.begin():
        other.execute(text("SELECT id FROM webhook_events WHERE id = :id FOR UPDATE"), {"id": event_id})

        started = time.monotonic()
        result = run_with_timeout(payments.process_pending_events, 10)
        waited = time.monotonic() - started

        assert (result.processed, result.failed, result.skipped) == (0, 0, 1)
        assert waited < 2.0  # it did not queue behind the lock
        assert event_state(event_id).processed_at is None  # untouched, not counted as a failure
        assert event_state(event_id).attempts == 0

    # The lock is released: the next pass picks it up.
    assert payments.process_pending_events(10).processed == 1


def test_process_event_can_report_skipped_instead_of_waiting():
    (event_id,) = paid_events(1)

    with engine.connect() as other, other.begin():
        other.execute(text("SELECT id FROM webhook_events WHERE id = :id FOR UPDATE"), {"id": event_id})
        assert run_with_timeout(lambda: payments.process_event(event_id, skip_locked=True)).outcome == "skipped"


# ---------- concurrent workers ----------

@pytest.mark.parametrize("round_number", range(10))
def test_two_workers_over_the_same_backlog_apply_each_event_exactly_once(round_number):
    event_ids = paid_events(50)
    barrier = threading.Barrier(2)

    def worker():
        barrier.wait()
        return payments.process_pending_events(100)

    with ThreadPoolExecutor(max_workers=2) as pool:
        passes = [f.result() for f in [pool.submit(worker), pool.submit(worker)]]

    assert sum(p.processed for p in passes) == 50  # nobody did the same event twice
    assert sum(p.failed for p in passes) == 0
    assert all(event_state(e).processed_at is not None for e in event_ids)
    assert scalar("SELECT count(*) FROM payments") == 50
    assert [r.status for r in all_rows("SELECT DISTINCT status FROM payments")] == ["applied"]
    assert scalar("SELECT count(*) FROM units WHERE status = 'sold'") == 50


# ---------- drain ----------

def test_the_drain_clears_a_backlog_bigger_than_one_batch(monkeypatch):
    monkeypatch.setattr(settings, "inbox_batch_size", 10)
    event_ids = paid_events(25)

    total = payments.drain_inbox()

    assert total == 25
    assert all(event_state(e).processed_at is not None for e in event_ids)


def test_the_drain_terminates_with_a_poison_event_and_leaves_it_visible(monkeypatch, max_attempts):
    monkeypatch.setattr(settings, "inbox_batch_size", 10)
    poison = make_poison_event()
    event_ids = paid_events(15)

    total = run_with_timeout(payments.drain_inbox, seconds=20)  # must come back: the poison event runs out of attempts

    assert total == 15
    assert all(event_state(e).processed_at is not None for e in event_ids)
    state = event_state(poison)
    assert (state.processed_at, state.attempts) == (None, 3)
    assert state.last_error


def test_the_drain_on_an_empty_inbox_returns_zero():
    assert payments.drain_inbox() == 0
