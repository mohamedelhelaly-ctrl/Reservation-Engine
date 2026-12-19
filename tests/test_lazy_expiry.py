"""Lazy expiry: create_hold takes over a unit whose hold has run out, inside its own
transaction. The sweeper (later) is cleanup only; nothing here depends on it.
"""
import threading
from concurrent.futures import ThreadPoolExecutor

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import text

from app.database import engine
from app.main import app
from app.services import history, holds
from app.services.errors import UnitUnavailable


def scalar(sql: str, **params):
    with engine.connect() as conn:
        return conn.execute(text(sql), params).scalar_one()


def make_hold_stale(hold_id) -> None:
    """Pretend the hold's time ran out a minute ago. The row still says 'active' and the
    unit still says 'held': exactly the state nobody has cleaned up yet."""
    with engine.begin() as conn:
        conn.execute(
            text("UPDATE holds SET expires_at = clock_timestamp() - interval '1 minute' WHERE id = :id"),
            {"id": hold_id},
        )


@pytest.fixture
def stale_hold():
    """Unit 1 held by 'old-buyer' through the real create_hold, then aged past its expiry."""
    old = holds.create_hold(1, "old-buyer")
    make_hold_stale(old.id)
    return old


def event_types(unit_id: int) -> list[str]:
    return [e.type for e in history.get_unit_history(unit_id)]


# ---------- the takeover ----------

def test_an_expired_hold_is_replaced_by_the_next_buyers_hold(stale_hold):
    new = holds.create_hold(1, "new-buyer")

    assert (new.buyer_id, new.status) == ("new-buyer", "active")
    assert scalar("SELECT status FROM units WHERE id = 1") == "held"
    assert scalar("SELECT current_hold_id FROM units WHERE id = 1") == new.id
    assert scalar("SELECT status FROM holds WHERE id = :id", id=stale_hold.id) == "expired"
    assert scalar("SELECT status FROM holds WHERE id = :id", id=new.id) == "active"
    assert scalar("SELECT count(*) FROM holds WHERE unit_id = 1 AND status = 'active'") == 1


def test_the_takeover_is_recorded_in_history_in_order(stale_hold):
    new = holds.create_hold(1, "new-buyer")

    events = history.get_unit_history(1)
    assert [e.type for e in events] == ["hold_created", "hold_expired", "hold_created"]
    assert events[1].hold_id == stale_hold.id
    assert events[1].details["detected_by"] == "create_hold"
    assert events[2].hold_id == new.id


def test_a_hold_that_has_not_expired_still_blocks(stale_hold):
    live = holds.create_hold(2, "live-buyer")  # unit 2: fresh hold, 10 minutes left

    with pytest.raises(UnitUnavailable):
        holds.create_hold(2, "other-buyer")

    assert scalar("SELECT status FROM holds WHERE id = :id", id=live.id) == "active"
    assert event_types(2) == ["hold_created"]  # no hold_expired


def test_a_sold_unit_is_never_released_even_if_its_hold_looks_old():
    old = holds.create_hold(1, "old-buyer")
    make_hold_stale(old.id)
    with engine.begin() as conn:
        conn.execute(text("UPDATE holds SET status = 'paid' WHERE id = :id"), {"id": old.id})
        conn.execute(text("UPDATE units SET status = 'sold', sold_to_buyer_id = 'old-buyer' WHERE id = 1"))

    with pytest.raises(UnitUnavailable):
        holds.create_hold(1, "new-buyer")

    assert scalar("SELECT status FROM units WHERE id = 1") == "sold"
    assert scalar("SELECT status FROM holds WHERE id = :id", id=old.id) == "paid"
    assert "hold_expired" not in event_types(1)


# ---------- one transaction ----------

def test_expiry_and_takeover_succeed_or_fail_together(stale_hold, monkeypatch):
    real_record_event = history.record_event

    def fail_on_hold_created(session, **kwargs):
        if kwargs["type"] == "hold_created":
            raise RuntimeError("history write failed")
        return real_record_event(session, **kwargs)  # the hold_expired write goes through

    monkeypatch.setattr(history, "record_event", fail_on_hold_created)

    with pytest.raises(RuntimeError):
        holds.create_hold(1, "new-buyer")

    # The expiry had already been written inside the transaction: it must be rolled back too.
    assert scalar("SELECT status FROM holds WHERE id = :id", id=stale_hold.id) == "active"
    assert scalar("SELECT current_hold_id FROM units WHERE id = 1") == stale_hold.id
    assert scalar("SELECT count(*) FROM holds") == 1
    assert event_types(1) == ["hold_created"]


def test_a_held_unit_whose_hold_is_not_active_is_reported_loudly_not_repaired(stale_hold):
    with engine.begin() as conn:  # impossible state: unit held, but its hold is 'paid'
        conn.execute(text("UPDATE holds SET status = 'paid' WHERE id = :id"), {"id": stale_hold.id})

    with pytest.raises(RuntimeError):
        holds.create_hold(1, "new-buyer")

    assert scalar("SELECT current_hold_id FROM units WHERE id = 1") == stale_hold.id
    assert scalar("SELECT count(*) FROM holds") == 1


# ---------- concurrency ----------

def test_many_buyers_racing_for_a_stale_unit_one_wins_and_expiry_happens_once(stale_hold):
    buyers = 15  # below the connection pool (20)
    barrier = threading.Barrier(buyers)

    def attempt(buyer: int):
        barrier.wait()
        try:
            return holds.create_hold(1, f"buyer-{buyer}")
        except UnitUnavailable:
            return None

    with ThreadPoolExecutor(max_workers=buyers) as pool:
        results = list(pool.map(attempt, range(buyers)))  # any other exception re-raises here

    winners = [r for r in results if r is not None]
    assert len(winners) == 1
    assert event_types(1).count("hold_expired") == 1  # the old hold was expired once, not 15 times
    assert scalar("SELECT status FROM holds WHERE id = :id", id=stale_hold.id) == "expired"
    assert scalar("SELECT count(*) FROM holds WHERE unit_id = 1 AND status = 'active'") == 1
    assert scalar("SELECT current_hold_id FROM units WHERE id = 1") == winners[0].id


# ---------- over HTTP ----------

def test_http_a_stale_unit_can_be_held_again_and_all_views_agree(stale_hold):
    client = TestClient(app)
    assert client.get("/units/1").json()["status"] == "available"  # reads already say so

    response = client.post("/units/1/holds", json={"buyer_id": "new-buyer"})
    assert response.status_code == 201
    hold = response.json()

    status = client.get("/units/1").json()
    assert (status["status"], status["hold_expires_at"]) == ("held", hold["expires_at"])
    types = [e["type"] for e in client.get("/units/1/history").json()["events"]]
    assert types == ["hold_created", "hold_expired", "hold_created"]
