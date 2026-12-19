"""GET /units/{id}/history: the append-only event log of one unit, in order."""
import json

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import text

from app.database import engine
from app.main import app


@pytest.fixture
def client():
    return TestClient(app)


def add_event(unit_id: int, type_: str, created_at: str = "clock_timestamp()", details=None, hold_id=None):
    """Insert one history row directly (nothing writes history yet). `created_at` is a SQL
    expression so tests can force ties or out-of-order timestamps."""
    with engine.begin() as conn:
        conn.execute(
            text(
                f"INSERT INTO unit_events (unit_id, type, hold_id, details, created_at) "
                f"VALUES (:unit_id, :type, :hold_id, CAST(:details AS jsonb), {created_at})"
            ),
            {
                "unit_id": unit_id,
                "type": type_,
                "hold_id": hold_id,
                "details": json.dumps(details) if details is not None else None,
            },
        )


def test_unit_without_events_has_empty_history(client):
    # The unit exists, so this is a normal answer, not a 404.
    response = client.get("/units/1/history")
    assert response.status_code == 200
    assert response.json() == {"unit_id": 1, "events": []}


def test_events_come_back_in_id_order_not_timestamp_order(client):
    # Inserted first, but with the LATER timestamp: ordering must follow id.
    add_event(1, "hold_created", created_at="timestamptz '2030-01-01 12:00:00+00'")
    add_event(1, "hold_expired", created_at="timestamptz '2030-01-01 11:00:00+00'")
    add_event(1, "hold_created", created_at="timestamptz '2030-01-01 12:00:00+00'")  # ties with the first

    events = client.get("/units/1/history").json()["events"]
    assert [e["type"] for e in events] == ["hold_created", "hold_expired", "hold_created"]
    assert [e["id"] for e in events] == sorted(e["id"] for e in events)


def test_only_this_units_events_are_returned(client):
    add_event(1, "hold_created")
    add_event(2, "hold_created")
    add_event(2, "hold_expired")

    assert [e["type"] for e in client.get("/units/1/history").json()["events"]] == ["hold_created"]
    assert len(client.get("/units/2/history").json()["events"]) == 2


def test_event_fields_are_returned_as_stored(client):
    add_event(1, "payment_received", details={"amount": "100.00", "reason": "late"})
    event = client.get("/units/1/history").json()["events"][0]
    assert set(event) == {"id", "type", "hold_id", "payment_id", "details", "created_at"}
    assert event["type"] == "payment_received"
    assert event["details"] == {"amount": "100.00", "reason": "late"}
    assert event["hold_id"] is None and event["payment_id"] is None


def test_unknown_unit_is_404(client):
    assert client.get("/units/9999/history").status_code == 404


def test_non_integer_id_is_422(client):
    assert client.get("/units/abc/history").status_code == 422
