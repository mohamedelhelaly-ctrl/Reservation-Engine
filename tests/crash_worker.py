"""Test helper (NOT a test): process webhook events and SIGKILL ourselves at a chosen point.

Run by tests/test_crash_recovery.py as a real subprocess:

    DATABASE_URL=<test db> python -m tests.crash_worker <point> [event_id]

SIGKILL cannot be caught: no `finally`, no rollback, no cleanup code runs. The connection
simply disappears, exactly like `docker kill`. Whatever the database kept is what a real
crash would leave behind.

The production code is NOT changed for this. We wrap real functions from the outside and
kill when the wrapped one is reached:

  after_payment_insert   the payments row is written, nothing else is
  before_last_history    payment, hold and unit are updated; only the closing history row is missing
  before_commit          every statement ran, the event is marked processed, COMMIT never happens
  after_commit           the commit is done; the process dies right after it
  mid_batch              process_pending_events over several events; dies after the 5th is committed

Exit code -9 (killed by SIGKILL) means the kill point was reached. Any other exit code means
the scenario did not go where the test expected, and the test fails on that.
"""
import os
import signal
import sys

from app.services import history, payments

KILL_AFTER_EVENTS = 5  # mid_batch: this many events are committed before the kill


def die() -> None:
    os.kill(os.getpid(), signal.SIGKILL)


def main(point: str, event_id: int | None) -> None:
    real_record_event = history.record_event
    real_mark_processed = payments._mark_processed
    real_process_event = payments.process_event

    if point == "after_payment_insert":
        def record_event(session, **kwargs):
            if kwargs["type"] == "payment_received":
                die()  # the first history row of process_event; the payment row is already inserted
            return real_record_event(session, **kwargs)
        history.record_event = record_event

    elif point == "before_last_history":
        def record_event(session, **kwargs):
            if kwargs["type"] in ("sale_confirmed", "payment_refund_required"):
                die()  # the last history row; every update before it has already been sent
            return real_record_event(session, **kwargs)
        history.record_event = record_event

    elif point == "before_commit":
        def mark_processed(session, event_id, result):
            real_mark_processed(session, event_id, result)
            die()  # the very last statement of the transaction ran; the commit has not
        payments._mark_processed = mark_processed

    elif point in ("after_commit", "mid_batch"):
        pass  # handled below, around the call to process_event

    else:
        raise SystemExit(f"unknown kill point {point!r}")

    if point == "mid_batch":
        done = 0

        def counting_process_event(event_id, *, skip_locked=False):
            nonlocal done
            result = real_process_event(event_id, skip_locked=skip_locked)  # commits this event
            done += 1
            if done == KILL_AFTER_EVENTS:
                die()
            return result

        payments.process_event = counting_process_event
        payments.process_pending_events(limit=100)
    else:
        payments.process_event(event_id)
        if point == "after_commit":
            die()

    # Reaching here means no kill point was hit. The test treats any exit code but -9 as a failure.
    print("finished without being killed", flush=True)


if __name__ == "__main__":
    main(sys.argv[1], int(sys.argv[2]) if len(sys.argv) > 2 else None)
