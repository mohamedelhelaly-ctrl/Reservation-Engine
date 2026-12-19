"""POST /webhooks/payments: the HTTP layer over webhook intake.

The endpoint must answer 200 for ANY body (never 422: a validation error would lose a
payment notification), only after the event is stored, and 5xx only when the database
is in trouble so that the gateway retries.
"""
import json
from concurrent.futures import ThreadPoolExecutor
import threading

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import text

from app.database import engine
from app.main import app
from app.schemas.webhook import WebhookPayload
from app.services import payments

SAMPLE = {
    "event_id": "evt-1",
    "event_type": "payment.succeeded",
    "payment_id": "pay-1",
    "hold_id": "6f1f6a50-0000-4000-8000-000000000001",
    "amount": "100.00",
    "currency": "USD",
    "paid_at": "2026-12-19T10:00:00Z",
}


@pytest.fixture
def client():
    return TestClient(app)


def stored_ids():
    with engine.connect() as conn:
        return [r[0] for r in conn.execute(text("SELECT gateway_event_id FROM webhook_events ORDER BY id"))]


def test_a_valid_event_is_received_and_stored(client):
    response = client.post("/webhooks/payments", json=SAMPLE)

    assert response.status_code == 200
    assert response.json() == {"status": "received"}
    assert stored_ids() == ["evt-1"]


def test_the_same_event_again_is_a_duplicate_and_still_200(client):
    client.post("/webhooks/payments", json=SAMPLE)
    response = client.post("/webhooks/payments", json=SAMPLE)

    assert response.status_code == 200
    assert response.json() == {"status": "duplicate"}
    assert stored_ids() == ["evt-1"]


@pytest.mark.parametrize(
    "body, content_type",
    [
        (b"this is not json", "text/plain"),
        (b"this is not json", "application/json"),
        (b"", "application/json"),
        (b"", None),
        (b"[1, 2]", "application/json"),
        (b'{"amount": NaN}', "application/json"),
        (b"\xff\xfe\x00", "application/octet-stream"),
        (b'{"event_id": "x", "amount": "not a number"}', "application/json"),
    ],
)
def test_garbage_is_stored_and_answered_200_never_422(client, body, content_type):
    headers = {"Content-Type": content_type} if content_type else {}
    response = client.post("/webhooks/payments", content=body, headers=headers)

    assert response.status_code == 200
    assert len(stored_ids()) == 1


def test_a_database_failure_is_a_5xx_and_nothing_is_stored(client, monkeypatch):
    def broken(*args, **kwargs):
        raise RuntimeError("database is down")

    monkeypatch.setattr(payments, "pg_insert", broken)
    failing_client = TestClient(app, raise_server_exceptions=False)

    response = failing_client.post("/webhooks/payments", json=SAMPLE)

    assert response.status_code >= 500
    assert stored_ids() == []


def test_30_simultaneous_posts_of_one_event_give_exactly_one_received(client):
    barrier = threading.Barrier(30)

    def post(_):
        barrier.wait()
        return client.post("/webhooks/payments", json=SAMPLE)

    with ThreadPoolExecutor(max_workers=30) as pool:
        responses = list(pool.map(post, range(30)))

    assert all(r.status_code == 200 for r in responses)
    statuses = sorted(r.json()["status"] for r in responses)
    assert statuses.count("received") == 1
    assert statuses.count("duplicate") == 29
    assert stored_ids() == ["evt-1"]


def test_the_documented_sample_validates_against_the_payload_schema():
    parsed = WebhookPayload.model_validate(SAMPLE)
    assert parsed.event_id == "evt-1"
    assert str(parsed.amount) == "100.00"


def test_openapi_documents_the_route_and_the_payload_shape(client):
    spec = client.get("/openapi.json").json()

    operation = spec["paths"]["/webhooks/payments"]["post"]
    schema = operation["requestBody"]["content"]["application/json"]["schema"]
    assert "WebhookPayload" in json.dumps(schema)
    assert "200" in operation["responses"]
