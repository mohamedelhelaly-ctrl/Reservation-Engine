"""create_hold: lock, check, insert. Real Postgres, real threads.

The first three tests are the ones that matter most: they fail if the unit row is not
locked (`SELECT ... FOR UPDATE`) before it is checked.
"""
import threading
import time
from concurrent.futures import ThreadPoolExecutor

import pytest
from sqlalchemy import text

from app.config import settings
from app.database import SessionLocal, engine
from app.services import history, holds
from app.services.errors import UnitNotFound, UnitUnavailable


def scalar(sql: str, **params):
    with engine.connect() as conn:
        return conn.execute(text(sql), params).scalar_one()


def start_in_thread(function, *args):
    """Run function(*args) in a thread; return (thread, outcome dict)."""
    outcome: dict = {}

    def run():
        try:
            outcome["result"] = function(*args)
        except Exception as exc:  # noqa: BLE001 - the test inspects exactly what was raised
            outcome["error"] = exc

    thread = threading.Thread(target=run)
    thread.start()
    return thread, outcome


@pytest.fixture
def unit_locked_by_someone_else():
    """Another transaction holds the row lock on unit 1 (as a concurrent hold/confirm would).
    Yields a function that sets unit 1 to 'held' and commits, releasing the lock."""
    session = SessionLocal()
    session.begin()
    session.execute(text("SELECT id FROM units WHERE id = 1 FOR UPDATE"))

    def commit_as_held():
        session.execute(
            text(
                "WITH h AS (INSERT INTO holds (unit_id, buyer_id, expires_at) "
                "VALUES (1, 'someone-else', clock_timestamp() + interval '5 minutes') RETURNING id) "
                "UPDATE units SET status = 'held', current_hold_id = (SELECT id FROM h) WHERE id = 1"
            )
        )
        session.commit()

    try:
        yield commit_as_held
    finally:
        session.rollback()  # no-op if already committed; releases the lock otherwise
        session.close()


# ---------- locking (the risky part) ----------

def test_create_hold_waits_for_the_row_lock_then_sees_the_committed_state(unit_locked_by_someone_else):
    thread, outcome = start_in_thread(holds.create_hold, 1, "buyer-b")

    thread.join(timeout=0.5)
    assert thread.is_alive(), "create_hold finished while another transaction held the unit lock"

    unit_locked_by_someone_else()  # the other transaction takes the unit and commits
    thread.join(timeout=5)
    assert not thread.is_alive()
    # After the lock was released it re-read the unit, saw 'held', and refused.
    assert isinstance(outcome.get("error"), UnitUnavailable)
    assert scalar("SELECT count(*) FROM holds WHERE unit_id = 1") == 1  # only the other one


def test_a_lock_on_one_unit_does_not_block_other_units(unit_locked_by_someone_else):
    thread, outcome = start_in_thread(holds.create_hold, 2, "buyer-b")
    thread.join(timeout=2)
    assert not thread.is_alive(), "holding unit 1's lock blocked a hold on unit 2"
    assert outcome["result"].unit_id == 2


def test_concurrent_buyers_on_one_unit_exactly_one_wins():
    buyers = 15  # stays below the connection pool size (20)
    barrier = threading.Barrier(buyers)

    def attempt(buyer: int):
        barrier.wait()  # release all threads at the same moment
        try:
            return holds.create_hold(1, f"buyer-{buyer}")
        except UnitUnavailable:
            return None

    with ThreadPoolExecutor(max_workers=buyers) as pool:
        results = list(pool.map(attempt, range(buyers)))  # any other exception re-raises here

    winners = [r for r in results if r is not None]
    assert len(winners) == 1
    assert scalar("SELECT count(*) FROM holds WHERE unit_id = 1") == 1
    assert scalar("SELECT count(*) FROM unit_events WHERE unit_id = 1 AND type = 'hold_created'") == 1
    assert scalar("SELECT status FROM units WHERE id = 1") == "held"
    assert scalar("SELECT current_hold_id FROM units WHERE id = 1") == winners[0].id


# ---------- behaviour ----------

def test_success_marks_the_unit_held_by_an_active_hold():
    hold = holds.create_hold(1, "buyer-a")

    assert (hold.unit_id, hold.buyer_id, hold.status) == (1, "buyer-a", "active")
    assert scalar("SELECT status FROM units WHERE id = 1") == "held"
    assert scalar("SELECT current_hold_id FROM units WHERE id = 1") == hold.id
    assert scalar("SELECT status FROM holds WHERE id = :id", id=hold.id) == "active"


def test_hold_lasts_hold_duration_seconds_from_the_database_clock(monkeypatch):
    monkeypatch.setattr(settings, "hold_duration_seconds", 30)  # not the 600 default
    hold = holds.create_hold(1, "buyer-a")

    seconds_left = scalar(
        "SELECT extract(epoch FROM expires_at - clock_timestamp()) FROM holds WHERE id = :id", id=hold.id
    )
    assert 28 <= seconds_left <= 30


def test_creating_a_hold_writes_a_hold_created_history_row():
    hold = holds.create_hold(1, "buyer-a")

    events = history.get_unit_history(1)
    assert [e.type for e in events] == ["hold_created"]
    assert events[0].hold_id == hold.id
    assert events[0].details["buyer_id"] == "buyer-a"


def test_second_hold_on_a_held_unit_is_refused_and_changes_nothing():
    first = holds.create_hold(1, "buyer-a")

    with pytest.raises(UnitUnavailable):
        holds.create_hold(1, "buyer-b")

    assert scalar("SELECT count(*) FROM holds WHERE unit_id = 1") == 1
    assert scalar("SELECT current_hold_id FROM units WHERE id = 1") == first.id
    assert scalar("SELECT count(*) FROM unit_events WHERE unit_id = 1") == 1


def test_sold_unit_cannot_be_held():
    with engine.begin() as conn:
        conn.execute(text("UPDATE units SET status = 'sold', sold_to_buyer_id = 'buyer-x' WHERE id = 1"))
    with pytest.raises(UnitUnavailable):
        holds.create_hold(1, "buyer-a")


def test_unknown_unit():
    with pytest.raises(UnitNotFound):
        holds.create_hold(9999, "buyer-a")


def test_hold_unit_and_history_are_one_transaction(monkeypatch):
    # If the last step (history) fails, the hold and the unit change must roll back with it.
    def failing_record_event(*args, **kwargs):
        raise RuntimeError("history write failed")

    monkeypatch.setattr(history, "record_event", failing_record_event)

    with pytest.raises(RuntimeError):
        holds.create_hold(1, "buyer-a")

    assert scalar("SELECT count(*) FROM holds") == 0
    assert scalar("SELECT status FROM units WHERE id = 1") == "available"
