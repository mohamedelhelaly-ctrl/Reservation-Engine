"""process_event: stage 2 of webhooks. Applies ONE stored event to holds, units and
payments in a single transaction, following the payment decision table.

Built one branch at a time. Events are created through the real intake
(record_webhook_event) and holds through the real create_hold, so these tests exercise
the same data the running system produces.
"""
import json
import threading
from concurrent.futures import ThreadPoolExecutor

import pytest
from sqlalchemy import text

from app.database import engine
from app.services import history, holds, payments


def scalar(sql: str, **params):
    with engine.connect() as conn:
        return conn.execute(text(sql), params).scalar_one()


def one_row(sql: str, **params):
    with engine.connect() as conn:
        return conn.execute(text(sql), params).one()


def make_event(hold_id, *, event_id="evt-1", payment_id="pay-1", amount="100.00", currency="USD", **extra) -> int:
    """Store a payment.succeeded event through the real intake; return webhook_events.id."""
    body = {
        "event_id": event_id,
        "event_type": "payment.succeeded",
        "payment_id": payment_id,
        "hold_id": str(hold_id),
        "amount": amount,
        "currency": currency,
        "paid_at": "2026-12-19T10:00:00Z",
    }
    body.update(extra)
    payments.record_webhook_event(json.dumps(body).encode())
    return scalar("SELECT id FROM webhook_events WHERE gateway_event_id = :e", e=event_id)


def event_types(unit_id: int) -> list[str]:
    return [e.type for e in history.get_unit_history(unit_id)]


# ---------- branch 1: normal (hold active, unit held by it) ----------

def test_a_payment_for_an_active_hold_sells_the_unit():
    hold = holds.create_hold(1, "buyer-a")
    event_id = make_event(hold.id)

    result = payments.process_event(event_id)

    assert result.outcome == "applied"
    assert scalar("SELECT status FROM holds WHERE id = :id", id=hold.id) == "paid"
    unit = one_row("SELECT status, current_hold_id, sold_to_buyer_id FROM units WHERE id = 1")
    assert (unit.status, unit.current_hold_id, unit.sold_to_buyer_id) == ("sold", hold.id, "buyer-a")


def test_the_payment_row_records_what_the_gateway_said_and_the_outcome():
    hold = holds.create_hold(1, "buyer-a")
    payments.process_event(make_event(hold.id, payment_id="pay-77", amount="100.10", currency="EUR"))

    payment = one_row("SELECT gateway_payment_id, hold_id, amount, currency, status, outcome_reason FROM payments")
    assert (payment.gateway_payment_id, payment.hold_id) == ("pay-77", hold.id)
    assert (str(payment.amount), payment.currency) == ("100.10", "EUR")
    assert payment.status == "applied"
    assert payment.outcome_reason  # every outcome says why


def test_the_event_is_marked_processed_with_its_result():
    hold = holds.create_hold(1, "buyer-a")
    event_id = make_event(hold.id)

    payments.process_event(event_id)

    row = one_row("SELECT processed_at, processing_result FROM webhook_events WHERE id = :id", id=event_id)
    assert row.processed_at is not None
    assert row.processing_result == "applied"


def test_history_records_the_payment_and_the_sale_in_order():
    hold = holds.create_hold(1, "buyer-a")
    payments.process_event(make_event(hold.id))

    assert event_types(1) == ["hold_created", "payment_received", "sale_confirmed"]
    payment_id = scalar("SELECT id FROM payments")
    received, sale = history.get_unit_history(1)[1:]
    assert (received.hold_id, received.payment_id) == (hold.id, payment_id)
    assert (sale.hold_id, sale.payment_id) == (hold.id, payment_id)


def test_only_the_paid_unit_changes():
    hold = holds.create_hold(1, "buyer-a")
    holds.create_hold(2, "buyer-b")

    payments.process_event(make_event(hold.id))

    assert scalar("SELECT status FROM units WHERE id = 2") == "held"
    assert scalar("SELECT count(*) FROM units WHERE status = 'sold'") == 1


def test_everything_is_applied_or_nothing_is(monkeypatch):
    hold = holds.create_hold(1, "buyer-a")
    event_id = make_event(hold.id)
    real_record_event = history.record_event

    def fail_on_sale(session, **kwargs):
        if kwargs["type"] == "sale_confirmed":
            raise RuntimeError("history write failed")
        return real_record_event(session, **kwargs)  # payment_received goes through

    monkeypatch.setattr(history, "record_event", fail_on_sale)

    with pytest.raises(RuntimeError):
        payments.process_event(event_id)

    # The payment row, the hold, the unit and payment_received were written inside the
    # transaction: all of them must be rolled back, and the event must stay pending.
    assert scalar("SELECT count(*) FROM payments") == 0
    assert scalar("SELECT status FROM holds WHERE id = :id", id=hold.id) == "active"
    assert scalar("SELECT status FROM units WHERE id = 1") == "held"
    assert event_types(1) == ["hold_created"]
    assert scalar("SELECT processed_at FROM webhook_events WHERE id = :id", id=event_id) is None


# ---------- branch 2: duplicates (no-op) ----------

def snapshot():
    """Everything a duplicate must leave exactly as it was."""
    with engine.connect() as conn:
        return (
            conn.execute(text("SELECT id, status, current_hold_id, sold_to_buyer_id FROM units ORDER BY id")).all(),
            conn.execute(text("SELECT id, status FROM holds ORDER BY created_at, id")).all(),
            conn.execute(text("SELECT id, gateway_payment_id, status, outcome_reason FROM payments ORDER BY id")).all(),
            conn.execute(text("SELECT id, unit_id, type, payment_id FROM unit_events ORDER BY id")).all(),
        )


def test_processing_the_same_event_twice_changes_nothing_the_second_time():
    hold = holds.create_hold(1, "buyer-a")
    event_id = make_event(hold.id)
    assert payments.process_event(event_id).outcome == "applied"
    before = snapshot()

    result = payments.process_event(event_id)

    assert result.outcome == "already_processed"
    assert snapshot() == before


def test_a_new_event_about_an_already_recorded_payment_is_a_no_op():
    # The gateway re-sends the same payment under a NEW event id.
    hold = holds.create_hold(1, "buyer-a")
    payments.process_event(make_event(hold.id, event_id="evt-1", payment_id="pay-1"))
    before = snapshot()

    second_event = make_event(hold.id, event_id="evt-2", payment_id="pay-1")
    result = payments.process_event(second_event)

    assert result.outcome == "duplicate"
    assert snapshot() == before  # no second payment, no second history rows, unit still sold once
    row = one_row("SELECT processed_at, processing_result FROM webhook_events WHERE id = :id", id=second_event)
    assert (row.processed_at is not None, row.processing_result) == (True, "duplicate")


def test_20_threads_processing_one_event_apply_it_exactly_once():
    hold = holds.create_hold(1, "buyer-a")
    event_id = make_event(hold.id)
    barrier = threading.Barrier(20)

    def run(_):
        barrier.wait()
        return payments.process_event(event_id).outcome

    with ThreadPoolExecutor(max_workers=20) as pool:
        outcomes = list(pool.map(run, range(20)))

    assert outcomes.count("applied") == 1
    assert outcomes.count("already_processed") == 19
    assert scalar("SELECT count(*) FROM payments") == 1
    assert event_types(1) == ["hold_created", "payment_received", "sale_confirmed"]


def test_two_events_for_one_payment_at_the_same_moment_make_one_payment():
    hold = holds.create_hold(1, "buyer-a")
    first = make_event(hold.id, event_id="evt-1", payment_id="pay-1")
    second = make_event(hold.id, event_id="evt-2", payment_id="pay-1")
    barrier = threading.Barrier(2)

    def run(event_id):
        barrier.wait()
        return payments.process_event(event_id).outcome

    with ThreadPoolExecutor(max_workers=2) as pool:
        outcomes = sorted(pool.map(run, [first, second]))

    assert outcomes == ["applied", "duplicate"]
    assert scalar("SELECT count(*) FROM payments") == 1
    assert scalar("SELECT count(*) FROM units WHERE status = 'sold'") == 1
    assert event_types(1) == ["hold_created", "payment_received", "sale_confirmed"]
