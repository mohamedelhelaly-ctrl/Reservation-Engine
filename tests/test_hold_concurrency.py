"""100 simultaneous holds: exactly one buyer wins each contested unit.

All threads wait on one barrier and call create_hold at the same instant. Every outcome
is classified as: a CreatedHold (won), UnitUnavailable (cleanly refused), or anything
else, which fails the test. Results are then checked in the DATABASE, not just in what
the functions returned.

"Wide" tests give each of the 100 buyers its own database connection, so 100 transactions
really fight for the same row lock. The production-pool test runs through the app's real
pool of 20 connections, where 80 requests first queue for a connection.
"""
import threading
import time

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.orm import sessionmaker

from app.config import settings
from app.database import engine
from app.services import holds
from app.services.errors import UnitUnavailable
from app.services.holds import CreatedHold

BUYERS = 100


@pytest.fixture
def wide_pool(monkeypatch):
    """Give create_hold a connection pool big enough for all 100 buyers at once."""
    wide_engine = create_engine(
        settings.database_url, pool_size=BUYERS, max_overflow=0, pool_pre_ping=True
    )
    # Pre-warm: open all connections BEFORE the race, so connection setup time does not
    # spread the threads out and hide the contention.
    connections = [wide_engine.connect() for _ in range(BUYERS)]
    for connection in connections:
        connection.close()  # goes back into the pool, still open
    monkeypatch.setattr(
        holds,
        "SessionLocal",
        sessionmaker(bind=wide_engine, autoflush=False, expire_on_commit=False),
    )
    yield
    wide_engine.dispose()


def stampede(calls: list[tuple[int, str]]) -> list:
    """Run create_hold(unit_id, buyer_id) for every call, all released at the same instant.
    Returns one outcome per call: a CreatedHold, or the exception that was raised."""
    barrier = threading.Barrier(len(calls))
    outcomes: list = [None] * len(calls)

    def run(index: int, unit_id: int, buyer_id: str) -> None:
        try:
            barrier.wait(timeout=30)
            outcomes[index] = holds.create_hold(unit_id, buyer_id)
        except Exception as exc:  # noqa: BLE001 - classified by the test, never swallowed
            outcomes[index] = exc

    threads = [
        threading.Thread(target=run, args=(i, unit_id, buyer_id))
        for i, (unit_id, buyer_id) in enumerate(calls)
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=60)
        assert not thread.is_alive(), "a buyer's request never finished"
    return outcomes


def split(outcomes: list) -> tuple[list[CreatedHold], list]:
    winners = [o for o in outcomes if isinstance(o, CreatedHold)]
    refused = [o for o in outcomes if isinstance(o, UnitUnavailable)]
    unexpected = [o for o in outcomes if not isinstance(o, (CreatedHold, UnitUnavailable))]
    # Any other exception (e.g. a raw IntegrityError) means the lock logic is wrong.
    assert unexpected == [], f"unexpected outcomes: {unexpected[:3]!r}"
    assert len(winners) + len(refused) == len(outcomes)
    return winners, refused


def assert_database_matches(contested_units: list[int], winners: list[CreatedHold]) -> None:
    """The database must show exactly one active hold per contested unit, held by the
    winner, with one history row, and nothing else changed."""
    with engine.connect() as conn:
        hold_rows = conn.execute(text("SELECT id, unit_id, buyer_id, status FROM holds")).all()
        event_rows = conn.execute(text("SELECT unit_id, type, hold_id FROM unit_events")).all()
        unit_rows = conn.execute(text("SELECT id, status, current_hold_id FROM units")).all()

    # holds: exactly one per contested unit, none anywhere else, all active
    assert sorted(h.unit_id for h in hold_rows) == sorted(contested_units)
    assert all(h.status == "active" for h in hold_rows)
    hold_by_unit = {h.unit_id: h for h in hold_rows}

    # the hold the function returned is the hold in the database
    assert sorted(w.unit_id for w in winners) == sorted(contested_units)
    for winner in winners:
        stored = hold_by_unit[winner.unit_id]
        assert (stored.id, stored.buyer_id) == (winner.id, winner.buyer_id)

    # history: one hold_created per winner, pointing at that hold, and nothing else
    assert sorted(e.unit_id for e in event_rows) == sorted(contested_units)
    assert all(e.type == "hold_created" for e in event_rows)
    assert {e.unit_id: e.hold_id for e in event_rows} == {u: hold_by_unit[u].id for u in contested_units}

    # units: contested ones are held by their hold; all others untouched
    for unit in unit_rows:
        if unit.id in contested_units:
            assert (unit.status, unit.current_hold_id) == ("held", hold_by_unit[unit.id].id)
        else:
            assert (unit.status, unit.current_hold_id) == ("available", None)

    # cross-check, independent of the above: held units == active holds, none doubled
    assert sum(1 for u in unit_rows if u.status == "held") == len(hold_rows)


# ---------- scenarios ----------

@pytest.mark.parametrize("round_number", range(5))  # 5 independent rounds per run
def test_100_different_buyers_one_unit_exactly_one_wins(wide_pool, round_number):
    outcomes = stampede([(1, f"buyer-{i}") for i in range(BUYERS)])

    winners, refused = split(outcomes)
    assert len(winners) == 1
    assert len(refused) == BUYERS - 1
    assert_database_matches([1], winners)


def test_same_buyer_clicking_100_times_still_gets_exactly_one_hold(wide_pool):
    # No idempotency key yet, so the repeats are refused like anyone else's.
    outcomes = stampede([(1, "impatient-buyer")] * BUYERS)

    winners, refused = split(outcomes)
    assert len(winners) == 1
    assert len(refused) == BUYERS - 1
    assert_database_matches([1], winners)


def test_100_buyers_over_10_units_exactly_one_winner_per_unit(wide_pool):
    units = list(range(1, 11))
    outcomes = stampede([(units[i % 10], f"buyer-{i}") for i in range(BUYERS)])  # 10 buyers per unit

    winners, refused = split(outcomes)
    assert len(winners) == 10
    assert len(refused) == 90
    assert_database_matches(units, winners)


def test_100_buyers_through_the_production_pool_of_20_exactly_one_wins():
    # No wide_pool: the app's real engine. 80 requests wait for a connection first.
    assert settings.db_pool_size < BUYERS
    outcomes = stampede([(1, f"buyer-{i}") for i in range(BUYERS)])

    winners, refused = split(outcomes)
    assert len(winners) == 1
    assert len(refused) == BUYERS - 1
    assert_database_matches([1], winners)


def test_readers_are_never_blocked_or_confused_during_the_stampede(wide_pool):
    seen: list[str] = []
    slowest = 0.0
    errors: list[Exception] = []
    stop = threading.Event()

    def reader() -> None:
        nonlocal slowest
        while not stop.is_set():
            started = time.perf_counter()
            try:
                seen.append(holds.get_unit_status(1).status)
            except Exception as exc:  # noqa: BLE001
                errors.append(exc)
            slowest = max(slowest, time.perf_counter() - started)

    reader_thread = threading.Thread(target=reader)
    reader_thread.start()
    try:
        outcomes = stampede([(1, f"buyer-{i}") for i in range(BUYERS)])
    finally:
        stop.set()
        reader_thread.join(timeout=10)

    winners, _ = split(outcomes)
    assert len(winners) == 1
    assert errors == []
    assert slowest < 1.0, f"a read took {slowest:.2f}s: reads must not wait for row locks"
    assert seen and set(seen) <= {"available", "held"}
    # Once the unit was seen held it never looks available again (no half-states, no flicker).
    if "held" in seen:
        assert "available" not in seen[seen.index("held"):]
    assert holds.get_unit_status(1).status == "held"
