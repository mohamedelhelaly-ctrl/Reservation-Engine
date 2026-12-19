"""Webhook intake (stage 1): store the raw event, ignore duplicates, never lose anything.

record_webhook_event(raw_body) must turn ANY bytes into exactly one webhook_events row
(or recognise it as a duplicate) and must never raise because of what the body contains.
Nothing is processed here: no payments, no unit changes.
"""
import hashlib
import json
import threading
from concurrent.futures import ThreadPoolExecutor

import pytest
from sqlalchemy import text

from app.database import engine
from app.services import payments


def valid_event(**overrides) -> bytes:
    event = {
        "event_id": "evt-1",
        "event_type": "payment.succeeded",
        "payment_id": "pay-1",
        "hold_id": "6f1f6a50-0000-4000-8000-000000000001",
        "amount": "100.00",
        "currency": "USD",
        "paid_at": "2026-12-19T10:00:00Z",
    }
    event.update(overrides)
    return json.dumps(event).encode()


def all_rows():
    with engine.connect() as conn:
        return conn.execute(
            text(
                "SELECT id, gateway_event_id, event_type, payload::text AS payload_text, "
                "received_at, processed_at, attempts, last_error FROM webhook_events ORDER BY id"
            )
        ).all()


def stored_payload(row):
    return json.loads(row.payload_text)


def count(table: str) -> int:
    with engine.connect() as conn:
        return conn.execute(text(f"SELECT count(*) FROM {table}")).scalar_one()


# ---------- the normal path ----------

def test_a_valid_event_is_stored_pending():
    result = payments.record_webhook_event(valid_event())

    assert (result.duplicate, result.gateway_event_id) == (False, "evt-1")
    [row] = all_rows()
    assert (row.gateway_event_id, row.event_type) == ("evt-1", "payment.succeeded")
    assert stored_payload(row) == json.loads(valid_event())
    assert row.received_at is not None
    assert (row.processed_at, row.attempts, row.last_error) == (None, 0, None)  # waiting for stage 2


def test_the_payload_is_stored_untouched():
    body = json.dumps(
        {"event_id": "evt-9", "amount": 100.10, "note": "caf\u00e9 \u2603", "nested": {"list": [1, "two", None, True]}}
    ).encode()

    payments.record_webhook_event(body)

    assert stored_payload(all_rows()[0]) == json.loads(body)


# ---------- duplicates ----------

def test_the_same_event_twice_is_stored_once():
    first = payments.record_webhook_event(valid_event())
    second = payments.record_webhook_event(valid_event())

    assert (first.duplicate, second.duplicate) == (False, True)
    assert len(all_rows()) == 1


def test_a_repeated_event_id_with_a_different_body_keeps_the_first():
    payments.record_webhook_event(valid_event(amount="100.00"))
    again = payments.record_webhook_event(valid_event(amount="999.00"))

    assert again.duplicate is True
    [row] = all_rows()
    assert stored_payload(row)["amount"] == "100.00"  # first write wins


# ---------- never lose a notification, whatever the body is ----------

NUL_ID_BODY = b'{"event_id": "a\\u0000b", "event_type": "payment.succeeded"}'

MALFORMED = [
    # id, body, expected event_type, real event id kept (None = a hash id is generated), expected payload
    ("not-json", b"this is not json", "unparseable", None, {"unparseable_body": "this is not json"}),
    ("empty-body", b"", "unparseable", None, {"unparseable_body": ""}),
    ("array", b"[1, 2, 3]", "unknown", None, [1, 2, 3]),
    ("bare-string", b'"hello"', "unknown", None, "hello"),
    ("bare-number", b"42", "unknown", None, 42),
    ("json-null", b"null", "unknown", None, None),
    ("no-event-id", b'{"event_type": "payment.succeeded"}', "payment.succeeded", None, {"event_type": "payment.succeeded"}),
    ("numeric-event-id", b'{"event_id": 123}', "unknown", None, {"event_id": 123}),
    ("empty-event-id", b'{"event_id": ""}', "unknown", None, {"event_id": ""}),
    ("blank-event-id", b'{"event_id": "   "}', "unknown", None, {"event_id": "   "}),
    ("invalid-utf8", b'{"event_id": "e\xff\xfe"}', "unparseable", None, {"unparseable_body": '{"event_id": "e\ufffd\ufffd"}'}),
    ("nan-constant", b'{"event_id": "e-nan", "amount": NaN}', "unknown", "e-nan", {"unparseable_body": '{"event_id": "e-nan", "amount": NaN}'}),
    (
        "nul-in-a-string",
        b'{"event_id": "e-nul", "event_type": "payment.succeeded", "note": "a\\u0000b"}',
        "payment.succeeded",
        "e-nul",
        {"unparseable_body": '{"event_id": "e-nul", "event_type": "payment.succeeded", "note": "a\\u0000b"}'},
    ),
    ("nul-in-the-event-id", NUL_ID_BODY, "payment.succeeded", None, {"unparseable_body": NUL_ID_BODY.decode()}),
    (
        "lone-surrogate",
        b'{"event_id": "e-sur", "note": "\\ud800"}',
        "unknown",
        "e-sur",
        {"unparseable_body": '{"event_id": "e-sur", "note": "\\ud800"}'},
    ),
    ("absurd-nesting", b"[" * 100_000 + b"]" * 100_000, "unparseable", None, "SKIP-PAYLOAD-CHECK"),
    ("huge-integer", b'{"event_id": "e-big", "n": ' + b"9" * 5000 + b"}", "unparseable", None, "SKIP-PAYLOAD-CHECK"),
]


@pytest.mark.parametrize("body, event_type, real_id, payload", [m[1:] for m in MALFORMED], ids=[m[0] for m in MALFORMED])
def test_any_body_is_stored_and_nothing_raises(body, event_type, real_id, payload):
    result = payments.record_webhook_event(body)  # must not raise

    [row] = all_rows()
    assert result.duplicate is False
    assert row.event_type == event_type
    if real_id is not None:
        assert row.gateway_event_id == real_id
    else:
        assert row.gateway_event_id == "unidentified:" + hashlib.sha256(body).hexdigest()
    assert row.gateway_event_id == result.gateway_event_id
    if payload != "SKIP-PAYLOAD-CHECK":
        assert stored_payload(row) == payload  # the original content is still there, nothing lost
    else:
        assert "unparseable_body" in stored_payload(row)


@pytest.mark.parametrize("body", [b"this is not json", b"[1, 2, 3]", b"", NUL_ID_BODY])
def test_the_same_garbage_twice_is_deduplicated_by_its_hash(body):
    first = payments.record_webhook_event(body)
    second = payments.record_webhook_event(body)

    assert (first.duplicate, second.duplicate) == (False, True)
    assert len(all_rows()) == 1


# ---------- failures are never silent ----------

def test_a_database_failure_propagates_and_stores_nothing(monkeypatch):
    def broken_insert(*args, **kwargs):
        raise RuntimeError("database down")

    monkeypatch.setattr(payments, "pg_insert", broken_insert)

    with pytest.raises(RuntimeError):  # the caller must see it, so the gateway gets a 5xx and retries
        payments.record_webhook_event(valid_event())

    assert all_rows() == []


def test_intake_touches_only_the_inbox():
    payments.record_webhook_event(valid_event())

    assert count("webhook_events") == 1
    assert (count("payments"), count("holds"), count("unit_events")) == (0, 0, 0)
    with engine.connect() as conn:
        assert conn.execute(text("SELECT count(*) FROM units WHERE status <> 'available'")).scalar_one() == 0


# ---------- concurrency ----------

def test_the_same_event_arriving_50_times_at_once_is_stored_once():
    barrier = threading.Barrier(50)

    def deliver(_):
        barrier.wait()
        return payments.record_webhook_event(valid_event())

    with ThreadPoolExecutor(max_workers=50) as pool:
        results = list(pool.map(deliver, range(50)))  # any exception re-raises here

    assert sum(1 for r in results if not r.duplicate) == 1  # exactly one stored it
    assert len(all_rows()) == 1


def test_100_different_events_at_once_are_all_stored():
    barrier = threading.Barrier(100)

    def deliver(n):
        barrier.wait()
        return payments.record_webhook_event(valid_event(event_id=f"evt-{n}", payment_id=f"pay-{n}"))

    with ThreadPoolExecutor(max_workers=100) as pool:
        results = list(pool.map(deliver, range(100)))

    assert all(not r.duplicate for r in results)
    assert len(all_rows()) == 100
    assert len({r.gateway_event_id for r in all_rows()}) == 100
