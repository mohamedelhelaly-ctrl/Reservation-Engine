"""The sweeper's service functions: release_stale_hold (one unit) and expire_stale_holds (one pass).

The sweeper is CLEANUP ONLY: it tidies the stored state of units whose hold ran out.
Correctness never depends on it, so these tests focus on being safe next to buyers,
other sweepers and crashes.
"""
import logging
import threading
from concurrent.futures import ThreadPoolExecutor

import pytest
from sqlalchemy import text

from app.database import SessionLocal, engine
from app.services import history, holds


def scalar(sql: str, **params):
    with engine.connect() as conn:
        return conn.execute(text(sql), params).scalar_one()


def make_stale(unit_id: int, minutes_ago: int = 1, buyer: str = "old-buyer"):
    """Unit held through the real create_hold, then its hold aged past expiry."""
    hold = holds.create_hold(unit_id, buyer)
    with engine.begin() as conn:
        conn.execute(
            text("UPDATE holds SET expires_at = clock_timestamp() - make_interval(mins => :m) WHERE id = :id"),
            {"m": minutes_ago, "id": hold.id},
        )
    return hold


def event_types(unit_id: int) -> list[str]:
    return [e.type for e in history.get_unit_history(unit_id)]


def unit_status(unit_id: int) -> str:
    return scalar("SELECT status FROM units WHERE id = :id", id=unit_id)


# ---------- release_stale_hold: one unit ----------

def test_a_stale_hold_is_released():
    old = make_stale(1)

    assert holds.release_stale_hold(1) is True

    assert unit_status(1) == "available"
    assert scalar("SELECT current_hold_id FROM units WHERE id = 1") is None
    assert scalar("SELECT status FROM holds WHERE id = :id", id=old.id) == "expired"
    events = history.get_unit_history(1)
    assert [e.type for e in events] == ["hold_created", "hold_expired"]
    assert events[1].hold_id == old.id
    assert events[1].details["detected_by"] == "sweeper"


def test_a_live_hold_is_left_alone():
    live = holds.create_hold(1, "buyer-a")  # 10 minutes left

    assert holds.release_stale_hold(1) is False

    assert unit_status(1) == "held"
    assert scalar("SELECT status FROM holds WHERE id = :id", id=live.id) == "active"
    assert event_types(1) == ["hold_created"]


def test_available_and_sold_units_are_left_alone():
    assert holds.release_stale_hold(1) is False  # available, nothing to do

    old = make_stale(2)
    with engine.begin() as conn:
        conn.execute(text("UPDATE holds SET status = 'paid' WHERE id = :id"), {"id": old.id})
        conn.execute(text("UPDATE units SET status = 'sold', sold_to_buyer_id = 'old-buyer' WHERE id = 2"))
    assert holds.release_stale_hold(2) is False
    assert unit_status(2) == "sold"
    assert "hold_expired" not in event_types(2)


def test_unknown_unit_is_just_false():
    assert holds.release_stale_hold(9999) is False


def test_running_twice_expires_once():
    make_stale(1)

    assert holds.release_stale_hold(1) is True
    assert holds.release_stale_hold(1) is False
    assert event_types(1).count("hold_expired") == 1


def test_a_unit_locked_by_someone_else_is_skipped_not_waited_for():
    make_stale(1)
    other = SessionLocal()
    other.begin()
    other.execute(text("SELECT id FROM units WHERE id = 1 FOR UPDATE"))  # e.g. a buyer mid-transaction
    try:
        done = threading.Event()
        result = []

        def sweep():
            result.append(holds.release_stale_hold(1))
            done.set()

        threading.Thread(target=sweep).start()
        assert done.wait(timeout=1.0), "the sweeper waited for a row lock instead of skipping it"
        assert result == [False]
        assert unit_status(1) == "held"  # untouched
    finally:
        other.rollback()
        other.close()

    assert holds.release_stale_hold(1) is True  # lock gone: the next pass handles it


def test_release_is_atomic(monkeypatch):
    old = make_stale(1)

    def failing_record_event(*args, **kwargs):
        raise RuntimeError("history write failed")

    monkeypatch.setattr(history, "record_event", failing_record_event)
    with pytest.raises(RuntimeError):
        holds.release_stale_hold(1)

    # hold and unit changes were rolled back together with the failed history write
    assert scalar("SELECT status FROM holds WHERE id = :id", id=old.id) == "active"
    assert unit_status(1) == "held"
    assert scalar("SELECT current_hold_id FROM units WHERE id = 1") == old.id


# ---------- expire_stale_holds: one pass ----------

def test_a_pass_respects_the_batch_limit_and_takes_the_oldest_first():
    for unit_id in range(1, 8):  # unit 1 expired longest ago (7 min), unit 7 most recently (1 min)
        make_stale(unit_id, minutes_ago=8 - unit_id)

    assert holds.expire_stale_holds(limit=3) == 3
    assert [unit_status(u) for u in range(1, 8)] == ["available"] * 3 + ["held"] * 4  # oldest three

    assert holds.expire_stale_holds(limit=3) == 3
    assert holds.expire_stale_holds(limit=3) == 1
    assert holds.expire_stale_holds(limit=3) == 0
    assert scalar("SELECT count(*) FROM units WHERE status <> 'available'") == 0


def test_one_failing_unit_does_not_stop_the_pass(monkeypatch, caplog):
    for unit_id in (1, 2, 3):
        make_stale(unit_id)
    real = holds.release_stale_hold

    def release_but_unit_2_breaks(unit_id):
        if unit_id == 2:
            raise RuntimeError("boom")
        return real(unit_id)

    monkeypatch.setattr(holds, "release_stale_hold", release_but_unit_2_breaks)
    with caplog.at_level(logging.ERROR):
        released = holds.expire_stale_holds(limit=10)

    assert released == 2
    assert [unit_status(u) for u in (1, 2, 3)] == ["available", "held", "available"]
    assert "unit 2" in caplog.text  # the failure is logged, not swallowed silently


def test_a_pass_with_nothing_to_do_returns_zero():
    holds.create_hold(1, "buyer-a")  # live hold only
    assert holds.expire_stale_holds(limit=10) == 0


# ---------- concurrency ----------

@pytest.mark.parametrize("round_number", range(20))
def test_sweeper_and_buyer_racing_for_a_stale_unit_both_orders_are_correct(round_number):
    old = make_stale(1)
    barrier = threading.Barrier(2)
    outcome = {}

    def sweeper():
        barrier.wait()
        try:
            outcome["sweeper"] = holds.release_stale_hold(1)
        except Exception as exc:  # noqa: BLE001 - asserted below, so a crashed sweeper cannot hide
            outcome["sweeper"] = exc

    def buyer():
        barrier.wait()
        try:
            outcome["buyer"] = holds.create_hold(1, "new-buyer")
        except Exception as exc:  # noqa: BLE001 - asserted below
            outcome["buyer"] = exc

    threads = [threading.Thread(target=sweeper), threading.Thread(target=buyer)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=30)

    assert isinstance(outcome["sweeper"], bool), f"the sweeper crashed: {outcome['sweeper']!r}"
    new = outcome["buyer"]
    assert not isinstance(new, Exception), f"the buyer was refused a stale unit: {new!r}"  # never a false 'unavailable'
    assert event_types(1).count("hold_expired") == 1  # the old hold was expired exactly once, by one of them
    assert scalar("SELECT status FROM holds WHERE id = :id", id=old.id) == "expired"
    assert scalar("SELECT count(*) FROM holds WHERE unit_id = 1 AND status = 'active'") == 1
    assert scalar("SELECT current_hold_id FROM units WHERE id = 1") == new.id


def test_five_sweepers_at_once_expire_the_hold_exactly_once():
    make_stale(1)
    barrier = threading.Barrier(5)

    def sweep(_):
        barrier.wait()
        return holds.release_stale_hold(1)

    with ThreadPoolExecutor(max_workers=5) as pool:
        results = list(pool.map(sweep, range(5)))

    assert results.count(True) == 1
    assert event_types(1).count("hold_expired") == 1
    assert unit_status(1) == "available"
