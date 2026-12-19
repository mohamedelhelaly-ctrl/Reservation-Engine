"""Small helpers shared by the inbox, worker and crash-recovery tests.

(tests/test_process_event.py has its own copies from before this file existed; they are
left as they are on purpose, so that file's history stays untouched.)
"""
import json

from sqlalchemy import text

from app.database import engine
from app.services import payments


def scalar(sql: str, **params):
    with engine.connect() as conn:
        return conn.execute(text(sql), params).scalar_one()


def one_row(sql: str, **params):
    with engine.connect() as conn:
        return conn.execute(text(sql), params).one()


def all_rows(sql: str, **params):
    with engine.connect() as conn:
        return conn.execute(text(sql), params).all()


def make_event(hold_id, *, event_id="evt-1", payment_id="pay-1", amount="100.00", currency="USD") -> int:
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
    payments.record_webhook_event(json.dumps(body).encode())
    return scalar("SELECT id FROM webhook_events WHERE gateway_event_id = :e", e=event_id)


def make_poison_event(event_id="poison-1") -> int:
    """A payment.succeeded event that can never be processed: it breaks the payload contract."""
    payments.record_webhook_event(json.dumps({"event_id": event_id, "event_type": "payment.succeeded"}).encode())
    return scalar("SELECT id FROM webhook_events WHERE gateway_event_id = :e", e=event_id)


def make_stale(hold_id) -> None:
    """Pretend the hold's time ran out a minute ago."""
    with engine.begin() as conn:
        conn.execute(
            text("UPDATE holds SET expires_at = clock_timestamp() - interval '1 minute' WHERE id = :id"),
            {"id": hold_id},
        )


def event_state(event_id: int):
    return one_row(
        "SELECT processed_at, processing_result, attempts, last_error FROM webhook_events WHERE id = :id",
        id=event_id,
    )
