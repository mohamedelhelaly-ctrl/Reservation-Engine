"""Idempotency-Key: optional, scoped per buyer; the same key returns the ORIGINAL hold.

Only successful holds are remembered. Without a key nothing is deduplicated.
"""
import threading
from concurrent.futures import ThreadPoolExecutor

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import text

from app.database import engine
from app.main import app
from app.services import history, holds
from app.services.errors import IdempotencyKeyReused, UnitUnavailable


def scalar(sql: str, **params):
    with engine.connect() as conn:
        return conn.execute(text(sql), params).scalar_one()


def make_hold_stale(hold_id) -> None:
    with engine.begin() as conn:
        conn.execute(
            text("UPDATE holds SET expires_at = clock_timestamp() - interval '1 minute' WHERE id = :id"),
            {"id": hold_id},
        )


def run_together(calls):
    """Call each zero-argument function in its own thread, all released at the same instant.
    Returns each result, or the exception it raised."""
    barrier = threading.Barrier(len(calls))

    def run(call):
        barrier.wait()
        try:
            return call()
        except Exception as exc:  # noqa: BLE001 - the test inspects exactly what was raised
            return exc

    with ThreadPoolExecutor(max_workers=len(calls)) as pool:
        return list(pool.map(run, calls))


# ---------- service level ----------

def test_same_buyer_and_key_returns_the_original_hold():
    first = holds.create_hold(1, "buyer-a", idempotency_key="k1")
    second = holds.create_hold(1, "buyer-a", idempotency_key="k1")

    assert first.replayed is False
    assert second.replayed is True
    assert second.id == first.id
    assert second.expires_at == first.expires_at  # the original, not a fresh deadline
    assert scalar("SELECT count(*) FROM holds") == 1
    assert [e.type for e in history.get_unit_history(1)] == ["hold_created"]


def test_without_a_key_nothing_is_deduplicated():
    holds.create_hold(1, "buyer-a")
    with pytest.raises(UnitUnavailable):
        holds.create_hold(1, "buyer-a")  # same buyer, no key: just another request for a held unit

    holds.create_hold(2, "buyer-a")  # the same buyer may hold other units
    assert scalar("SELECT count(*) FROM holds WHERE buyer_id = 'buyer-a'") == 2  # NULL keys never conflict


def test_keys_are_scoped_per_buyer():
    a = holds.create_hold(1, "buyer-a", idempotency_key="shared-key")

    # B has never used this key. On the unit A holds, B must be refused, NOT handed A's hold.
    with pytest.raises(UnitUnavailable):
        holds.create_hold(1, "buyer-b", idempotency_key="shared-key")

    # On another unit the same key text is simply B's own, independent key.
    b = holds.create_hold(2, "buyer-b", idempotency_key="shared-key")
    assert b.id != a.id and not b.replayed


def test_the_same_key_on_another_unit_is_rejected():
    holds.create_hold(1, "buyer-a", idempotency_key="k1")

    with pytest.raises(IdempotencyKeyReused):
        holds.create_hold(2, "buyer-a", idempotency_key="k1")

    assert scalar("SELECT count(*) FROM holds WHERE unit_id = 2") == 0
    assert scalar("SELECT status FROM units WHERE id = 2") == "available"


def test_replay_after_the_hold_expired_and_someone_else_took_the_unit_returns_the_original():
    original = holds.create_hold(1, "buyer-a", idempotency_key="k1")
    make_hold_stale(original.id)
    taker = holds.create_hold(1, "buyer-b")  # lazy expiry: B takes the unit over

    replay = holds.create_hold(1, "buyer-a", idempotency_key="k1")

    assert replay.replayed is True and replay.id == original.id
    assert replay.status == "expired"  # the hold as it is now, not a new attempt
    assert scalar("SELECT count(*) FROM holds") == 2  # nothing new was created
    assert scalar("SELECT current_hold_id FROM units WHERE id = 1") == taker.id  # B still has the unit


def test_replay_of_a_paid_hold_shows_it_as_paid():
    original = holds.create_hold(1, "buyer-a", idempotency_key="k1")
    with engine.begin() as conn:
        conn.execute(text("UPDATE holds SET status = 'paid' WHERE id = :id"), {"id": original.id})
        conn.execute(text("UPDATE units SET status = 'sold', sold_to_buyer_id = 'buyer-a' WHERE id = 1"))

    replay = holds.create_hold(1, "buyer-a", idempotency_key="k1")

    assert replay.replayed is True and replay.id == original.id
    assert replay.status == "paid"


def test_a_refused_attempt_is_not_remembered():
    holds.create_hold(1, "buyer-a")
    with pytest.raises(UnitUnavailable):
        holds.create_hold(1, "buyer-b", idempotency_key="k1")  # refused: nothing stored

    later = holds.create_hold(2, "buyer-b", idempotency_key="k1")  # same key, now a fresh request

    assert later.replayed is False and later.unit_id == 2


# ---------- concurrency ----------

def test_a_double_submit_at_the_same_instant_creates_one_hold_and_everyone_gets_it():
    attempts = 15  # below the connection pool (20)
    results = run_together(
        [lambda: holds.create_hold(1, "buyer-a", idempotency_key="k1")] * attempts
    )

    holds_returned = [r for r in results if not isinstance(r, Exception)]
    assert len(holds_returned) == attempts, f"unexpected failures: {[r for r in results if isinstance(r, Exception)][:3]!r}"
    assert len({h.id for h in holds_returned}) == 1  # all the same hold
    assert sum(1 for h in holds_returned if not h.replayed) == 1  # exactly one created it
    assert scalar("SELECT count(*) FROM holds") == 1
    assert [e.type for e in history.get_unit_history(1)] == ["hold_created"]


@pytest.mark.parametrize("round_number", range(10))
def test_one_key_used_for_two_units_at_the_same_instant_only_one_succeeds(round_number):
    results = run_together(
        [
            lambda: holds.create_hold(1, "buyer-a", idempotency_key="k1"),
            lambda: holds.create_hold(2, "buyer-a", idempotency_key="k1"),
        ]
    )

    created = [r for r in results if not isinstance(r, Exception)]
    rejected = [r for r in results if isinstance(r, IdempotencyKeyReused)]
    other = [r for r in results if isinstance(r, Exception) and not isinstance(r, IdempotencyKeyReused)]
    assert other == [], f"expected a clean IdempotencyKeyReused, got {other!r}"  # never a raw IntegrityError
    assert len(created) == 1 and len(rejected) == 1
    assert scalar("SELECT count(*) FROM holds WHERE idempotency_key = 'k1'") == 1


# ---------- over HTTP ----------

@pytest.fixture
def client():
    return TestClient(app)


def post(client, unit_id=1, buyer="buyer-a", key=None):
    headers = {} if key is None else {"Idempotency-Key": key}
    return client.post(f"/units/{unit_id}/holds", json={"buyer_id": buyer}, headers=headers)


def test_http_first_request_is_201_and_a_retry_is_200_with_the_same_body(client):
    first = post(client, key="k1")
    retry = post(client, key="k1")

    assert first.status_code == 201
    assert retry.status_code == 200
    assert retry.json() == first.json()
    assert len(client.get("/units/1/history").json()["events"]) == 1


def test_http_without_the_header_a_repeat_is_409(client):
    assert post(client).status_code == 201
    assert post(client).status_code == 409


def test_http_the_same_key_for_another_unit_is_422(client):
    assert post(client, unit_id=1, key="k1").status_code == 201
    response = post(client, unit_id=2, key="k1")

    assert response.status_code == 422
    assert client.get("/units/2").json()["status"] == "available"


def test_http_another_buyer_may_use_the_same_key_text(client):
    assert post(client, unit_id=1, buyer="buyer-a", key="k1").status_code == 201
    assert post(client, unit_id=2, buyer="buyer-b", key="k1").status_code == 201


@pytest.mark.parametrize("bad_key", ["", "   ", " padded", "padded ", "x" * 256])
def test_http_an_invalid_key_is_422_and_nothing_is_created(client, bad_key):
    assert post(client, key=bad_key).status_code == 422
    assert scalar("SELECT count(*) FROM holds") == 0


def test_http_a_key_of_255_characters_is_accepted(client):
    assert post(client, key="x" * 255).status_code == 201
