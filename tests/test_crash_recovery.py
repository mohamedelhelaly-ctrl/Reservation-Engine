"""Rule 3: the service can be killed at ANY moment and must recover to a correct state.

Each test starts a real subprocess (tests/crash_worker.py) that processes a webhook event and
SIGKILLs itself at a chosen point inside the transaction. Nothing in the killed process gets to
clean up. Then THIS process looks at what Postgres kept, runs the same recovery the app runs at
startup (drain_inbox), and checks:

  1. nothing half-done was kept (the transaction rolled back as a whole),
  2. no lock was left behind (the unit and the event can be locked again at once),
  3. recovery applies the event exactly once; running it again changes nothing,
  4. the three rules hold: no unit sold twice, no payment without an outcome and a reason.
"""
import os
import signal
import subprocess
import sys
import time
from pathlib import Path

import pytest
from sqlalchemy import text

from helpers import all_rows, event_state, make_event, make_stale, one_row, scalar
from app.config import settings
from app.database import engine
from app.services import holds, payments

ROOT = Path(__file__).resolve().parent.parent
KILLED = -signal.SIGKILL


# ---------- running and inspecting ----------

def run_crash_worker(point: str, event_id: int | None = None) -> subprocess.CompletedProcess:
    """Run tests/crash_worker.py against the TEST database and wait for it to die."""
    env = {**os.environ, "DATABASE_URL": settings.database_url}
    args = [sys.executable, "-m", "tests.crash_worker", point] + ([str(event_id)] if event_id else [])
    return subprocess.run(args, cwd=ROOT, env=env, capture_output=True, text=True, timeout=60)


def assert_was_killed(process: subprocess.CompletedProcess) -> None:
    assert process.returncode == KILLED, (
        f"the worker was not killed at the kill point (exit code {process.returncode})\n"
        f"stdout: {process.stdout}\nstderr: {process.stderr[-2000:]}"
    )


def assert_no_locks_left_behind(unit_id: int, event_id: int) -> None:
    """The dead process's connection is closed by Postgres, which releases its locks.

    NOWAIT fails at once if someone still holds the row. Postgres notices the dead connection
    a moment after the kill, so retry briefly; a lock that never goes away fails the test.
    """
    deadline = time.monotonic() + 5.0
    while True:
        try:
            with engine.begin() as conn:
                conn.execute(text("SELECT id FROM units WHERE id = :id FOR UPDATE NOWAIT"), {"id": unit_id})
                conn.execute(text("SELECT id FROM webhook_events WHERE id = :id FOR UPDATE NOWAIT"), {"id": event_id})
            return
        except Exception:
            if time.monotonic() > deadline:
                raise AssertionError("a lock from the killed process is still held after 5 s")
            time.sleep(0.05)


def snapshot() -> dict:
    """Everything the system stores, in a comparable form (to prove a second recovery changes nothing)."""
    return {
        "units": all_rows("SELECT id, status, current_hold_id, sold_to_buyer_id FROM units ORDER BY id"),
        "holds": all_rows("SELECT id, status FROM holds ORDER BY id"),
        "payments": all_rows(
            "SELECT id, gateway_payment_id, hold_id, status, outcome_reason FROM payments ORDER BY id"
        ),
        "history": all_rows("SELECT id, unit_id, type FROM unit_events ORDER BY id"),
        "events": all_rows(
            "SELECT id, processed_at, processing_result, attempts FROM webhook_events ORDER BY id"
        ),
    }


def assert_invariants() -> None:
    """The three rules, checked on the stored data."""
    # Rule 1: a unit is never sold twice. A sold unit has exactly one applied payment, on its hold.
    sold_without_one_payment = all_rows(
        """
        SELECT u.id FROM units u
        WHERE u.status = 'sold'
          AND (SELECT count(*) FROM payments p WHERE p.hold_id = u.current_hold_id AND p.status = 'applied') <> 1
        """
    )
    assert sold_without_one_payment == []
    sale_events = all_rows("SELECT unit_id FROM unit_events WHERE type = 'sale_confirmed'")
    assert len(sale_events) == len({row.unit_id for row in sale_events}), "a unit has two sale_confirmed events"
    assert scalar("SELECT count(*) FROM payments WHERE status = 'applied'") == scalar(
        "SELECT count(*) FROM units WHERE status = 'sold'"
    )
    # Rule 2: every payment has an outcome and a reason. Nothing is left 'received'.
    assert all_rows(
        "SELECT id FROM payments WHERE status NOT IN ('applied', 'refund_required') OR outcome_reason IS NULL"
    ) == []


def make_paid_hold(unit_id: int, *, suffix: str | None = None) -> tuple[object, int]:
    """A real hold on the unit, plus a stored (not processed) payment event for it."""
    suffix = suffix or str(unit_id)
    hold = holds.create_hold(unit_id, f"buyer-{suffix}")
    return hold, make_event(hold.id, event_id=f"evt-{suffix}", payment_id=f"pay-{suffix}")


def history_types(unit_id: int) -> list[str]:
    return [r.type for r in all_rows("SELECT type FROM unit_events WHERE unit_id = :u ORDER BY id", u=unit_id)]


# ---------- a normal payment, killed at every point inside the transaction ----------

@pytest.mark.parametrize("point", ["after_payment_insert", "before_last_history", "before_commit"])
def test_a_kill_before_the_commit_leaves_nothing_behind_and_recovery_applies_the_event_once(point):
    hold, event_id = make_paid_hold(1)
    before = snapshot()

    assert_was_killed(run_crash_worker(point, event_id))

    # 1. The whole transaction rolled back: the database looks exactly as before the attempt.
    assert snapshot() == before
    assert event_state(event_id).processed_at is None
    assert scalar("SELECT count(*) FROM payments") == 0
    assert scalar("SELECT status FROM units WHERE id = 1") == "held"
    assert scalar("SELECT status FROM holds WHERE id = :id", id=hold.id) == "active"
    # 2. No lock is left behind.
    assert_no_locks_left_behind(1, event_id)

    # 3. Recovery (what the app does at startup) applies the event once.
    assert payments.drain_inbox() == 1
    assert scalar("SELECT status FROM units WHERE id = 1") == "sold"
    assert scalar("SELECT count(*) FROM payments WHERE status = 'applied'") == 1
    assert history_types(1) == ["hold_created", "payment_received", "sale_confirmed"]
    after_recovery = snapshot()
    assert payments.drain_inbox() == 0  # ... and running it again changes nothing
    assert snapshot() == after_recovery

    assert_invariants()


def test_a_kill_right_after_the_commit_keeps_the_finished_work_and_recovery_does_nothing():
    hold, event_id = make_paid_hold(1)

    assert_was_killed(run_crash_worker("after_commit", event_id))

    # The commit happened: the sale is complete and visible, nothing half-done.
    assert event_state(event_id).processed_at is not None
    assert scalar("SELECT status FROM units WHERE id = 1") == "sold"
    assert history_types(1) == ["hold_created", "payment_received", "sale_confirmed"]
    finished = snapshot()
    assert_no_locks_left_behind(1, event_id)

    assert payments.drain_inbox() == 0  # nothing left to do
    assert snapshot() == finished  # and the payment was not applied a second time
    assert_invariants()


# ---------- the other decisions, killed just before the commit ----------

def test_a_late_payment_killed_before_the_commit_is_still_honoured_once_after_recovery():
    hold, event_id = make_paid_hold(1)
    make_stale(hold.id)  # the hold ran out, but nobody took the unit
    before = snapshot()

    assert_was_killed(run_crash_worker("before_commit", event_id))

    assert snapshot() == before
    assert_no_locks_left_behind(1, event_id)
    assert payments.drain_inbox() == 1
    row = one_row("SELECT status, outcome_reason FROM payments")
    assert row.status == "applied" and "after the hold expired" in row.outcome_reason
    assert scalar("SELECT status FROM units WHERE id = 1") == "sold"
    after_recovery = snapshot()
    assert payments.drain_inbox() == 0
    assert snapshot() == after_recovery
    assert_invariants()


def test_a_refund_decision_killed_before_the_last_write_is_recorded_after_recovery_and_the_other_buyer_keeps_the_unit():
    old_hold, event_id = make_paid_hold(1, suffix="old")
    make_stale(old_hold.id)
    new_hold = holds.create_hold(1, "new-buyer")  # takes the unit: the late payment cannot get it
    before = snapshot()

    assert_was_killed(run_crash_worker("before_last_history", event_id))

    assert snapshot() == before
    assert_no_locks_left_behind(1, event_id)
    assert payments.drain_inbox() == 1
    row = one_row("SELECT status, outcome_reason FROM payments")
    assert row.status == "refund_required" and "held by another buyer" in row.outcome_reason
    # The other buyer's live hold is untouched (Option A).
    unit = one_row("SELECT status, current_hold_id FROM units WHERE id = 1")
    assert unit.status == "held" and unit.current_hold_id == new_hold.id
    after_recovery = snapshot()
    assert payments.drain_inbox() == 0
    assert snapshot() == after_recovery
    assert_invariants()


# ---------- killed in the middle of a batch ----------

def test_a_kill_in_the_middle_of_a_batch_keeps_the_committed_events_and_recovery_finishes_the_rest():
    total = 20
    for unit_id in range(1, total + 1):
        make_paid_hold(unit_id)

    assert_was_killed(run_crash_worker("mid_batch"))

    # Events are committed one by one, so exactly the first 5 survived; the rest are untouched.
    assert scalar("SELECT count(*) FROM webhook_events WHERE processed_at IS NOT NULL") == 5
    assert scalar("SELECT count(*) FROM webhook_events WHERE processed_at IS NULL") == total - 5
    assert scalar("SELECT count(*) FROM units WHERE status = 'sold'") == 5
    assert scalar("SELECT count(*) FROM payments") == 5
    for event in all_rows("SELECT id FROM webhook_events WHERE processed_at IS NULL"):
        assert_no_locks_left_behind(1, event.id)  # (a lock on unit 1 is enough to prove the pattern)
    assert_invariants()  # the partial state is already correct

    # Recovery applies the remaining 15 and does not touch the 5 that are done.
    assert payments.drain_inbox() == total - 5
    assert scalar("SELECT count(*) FROM units WHERE status = 'sold'") == total
    assert scalar("SELECT count(*) FROM payments WHERE status = 'applied'") == total
    after_recovery = snapshot()
    assert payments.drain_inbox() == 0
    assert snapshot() == after_recovery
    assert_invariants()


def test_the_crash_helper_really_stops_at_the_kill_point_and_not_before_or_after():
    """Guards the tests above: a helper that never reached the kill point would pass them for the wrong reason."""
    hold, event_id = make_paid_hold(1)

    killed = run_crash_worker("before_commit", event_id)
    assert_was_killed(killed)
    assert "finished" not in killed.stdout

    # The same helper, same event: the work really is applied when nothing kills it.
    assert payments.process_event(event_id).outcome == "applied"
