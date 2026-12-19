"""GET /units/{id}: reports availability, with lazy expiry decided by the database clock."""
import pytest
from fastapi.testclient import TestClient
from sqlalchemy import text

from app.database import engine
from app.main import app


@pytest.fixture
def client():
    return TestClient(app)


def make_held_unit(unit_id: int, expires_in: str) -> None:
    """Put a unit in the stored state 'held' by an active hold. `expires_in` is a Postgres
    interval, e.g. '5 minutes' or '-1 minute' (negative = already past)."""
    with engine.begin() as conn:
        hold_id = conn.execute(
            text(
                "INSERT INTO holds (unit_id, buyer_id, status, expires_at) "
                "VALUES (:unit_id, 'buyer-1', 'active', clock_timestamp() + CAST(:expires_in AS interval)) "
                "RETURNING id"
            ),
            {"unit_id": unit_id, "expires_in": expires_in},
        ).scalar_one()
        conn.execute(
            text("UPDATE units SET status = 'held', current_hold_id = :hold_id WHERE id = :unit_id"),
            {"hold_id": hold_id, "unit_id": unit_id},
        )


def test_fresh_unit_is_available(client):
    response = client.get("/units/1")
    assert response.status_code == 200
    assert response.json() == {"id": 1, "status": "available", "hold_expires_at": None}


def test_held_unit_reports_held_and_when_the_hold_ends(client):
    make_held_unit(1, "5 minutes")
    body = client.get("/units/1").json()
    assert body["status"] == "held"
    assert body["hold_expires_at"] is not None


def test_expired_hold_reports_available_even_if_never_cleaned_up(client):
    # Lazy expiry: the row still says 'held' (no sweeper has run), but the hold's
    # expires_at is in the past, so the unit is available. Correctness must not
    # depend on the sweeper.
    make_held_unit(1, "-1 minute")
    with engine.connect() as conn:
        stored = conn.execute(text("SELECT status FROM units WHERE id = 1")).scalar_one()
    assert stored == "held"  # precondition: the stored state really is stale

    body = client.get("/units/1").json()
    assert body == {"id": 1, "status": "available", "hold_expires_at": None}


def test_sold_unit_reports_sold(client):
    with engine.begin() as conn:
        conn.execute(text("UPDATE units SET status = 'sold', sold_to_buyer_id = 'buyer-1' WHERE id = 1"))
    assert client.get("/units/1").json() == {"id": 1, "status": "sold", "hold_expires_at": None}


def test_other_units_are_not_affected(client):
    make_held_unit(1, "5 minutes")
    assert client.get("/units/2").json()["status"] == "available"


def test_unknown_unit_is_404(client):
    assert client.get("/units/9999").status_code == 404


def test_non_integer_id_is_422(client):
    assert client.get("/units/abc").status_code == 422
