"""POST /units/{id}/holds: the HTTP layer over create_hold (mapping and validation only)."""
import pytest
from fastapi.testclient import TestClient
from sqlalchemy import text

from app.database import engine
from app.main import app


@pytest.fixture
def client():
    return TestClient(app)


def post_hold(client, unit_id=1, body=None):
    return client.post(f"/units/{unit_id}/holds", json={"buyer_id": "buyer-a"} if body is None else body)


def test_create_hold_returns_201_with_the_hold(client):
    response = post_hold(client)

    assert response.status_code == 201
    body = response.json()
    assert set(body) == {"id", "unit_id", "buyer_id", "status", "expires_at"}
    assert (body["unit_id"], body["buyer_id"], body["status"]) == (1, "buyer-a", "active")


def test_the_unit_then_shows_as_held_and_history_records_it(client):
    hold = post_hold(client).json()

    status = client.get("/units/1").json()
    assert status["status"] == "held"
    assert status["hold_expires_at"] == hold["expires_at"]

    events = client.get("/units/1/history").json()["events"]
    assert [e["type"] for e in events] == ["hold_created"]
    assert events[0]["hold_id"] == hold["id"]


def test_second_hold_on_the_same_unit_is_409(client):
    assert post_hold(client, body={"buyer_id": "buyer-a"}).status_code == 201
    response = post_hold(client, body={"buyer_id": "buyer-b"})

    assert response.status_code == 409
    # the first buyer still has it
    with engine.connect() as conn:
        buyer = conn.execute(
            text("SELECT h.buyer_id FROM units u JOIN holds h ON h.id = u.current_hold_id WHERE u.id = 1")
        ).scalar_one()
    assert buyer == "buyer-a"


def test_other_units_are_not_affected(client):
    post_hold(client, unit_id=1)
    assert post_hold(client, unit_id=2).status_code == 201


def test_unknown_unit_is_404(client):
    assert post_hold(client, unit_id=9999).status_code == 404


def test_non_integer_unit_id_is_422(client):
    assert post_hold(client, unit_id="abc").status_code == 422


@pytest.mark.parametrize(
    "body",
    [
        {},  # buyer_id missing
        {"buyer_id": ""},
        {"buyer_id": "   "},  # whitespace only
        {"buyer_id": "x" * 129},  # too long
        {"buyer_id": 123},  # not a string
    ],
)
def test_invalid_body_is_422_and_nothing_is_written(client, body):
    assert post_hold(client, body=body).status_code == 422
    with engine.connect() as conn:
        assert conn.execute(text("SELECT count(*) FROM holds")).scalar_one() == 0


def test_buyer_id_is_trimmed(client):
    assert post_hold(client, body={"buyer_id": "  buyer-a  "}).json()["buyer_id"] == "buyer-a"
