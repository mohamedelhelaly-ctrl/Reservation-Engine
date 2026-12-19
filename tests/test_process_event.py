"""process_event: stage 2 of webhooks. Applies ONE stored event to holds, units and
payments in a single transaction, following the payment decision table.

Built one branch at a time. Events are created through the real intake
(record_webhook_event) and holds through the real create_hold, so these tests exercise
the same data the running system produces.
"""
import json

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
