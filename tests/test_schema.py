"""Schema tests, run against a real Postgres (never SQLite).

They prove two things:
  1. the migration and the models agree, and the seed is there;
  2. the DATABASE rejects rule violations by itself, without any app code.

Needs the Compose database: `docker compose up -d db`.
"""
from pathlib import Path

import psycopg.errors
import pytest
from alembic import command
from alembic.config import Config
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError

from app.database import engine

ALEMBIC_INI = Path(__file__).resolve().parent.parent / "alembic.ini"


def alembic_config() -> Config:
    config = Config(str(ALEMBIC_INI))
    # Absolute path, so the tests work from any working directory.
    config.set_main_option("script_location", str(ALEMBIC_INI.parent / "alembic"))
    return config


@pytest.fixture(scope="session", autouse=True)
def migrated_database():
    # Idempotent: does nothing if the database is already at head.
    command.upgrade(alembic_config(), "head")


@pytest.fixture
def conn():
    """A connection inside a transaction that is ALWAYS rolled back, so tests leave no trace."""
    with engine.connect() as connection:
        transaction = connection.begin()
        try:
            yield connection
        finally:
            transaction.rollback()


def insert_hold(conn, unit_id, buyer_id="buyer-1", status="active", key=None):
    conn.execute(
        text(
            "INSERT INTO holds (unit_id, buyer_id, status, expires_at, idempotency_key) "
            "VALUES (:unit_id, :buyer_id, :status, clock_timestamp() + interval '10 minutes', :key)"
        ),
        {"unit_id": unit_id, "buyer_id": buyer_id, "status": status, "key": key},
    )


def violated_constraint(error: IntegrityError) -> str:
    # The name of the constraint Postgres reports. Asserting it proves the RIGHT rule fired,
    # not just that "something" failed.
    return error.orig.diag.constraint_name


# ---------- migration and seed ----------

def test_models_and_migration_have_not_drifted():
    # Raises CommandError if the models differ from what the migrations build.
    command.check(alembic_config())


def test_seed_has_500_available_units(conn):
    count, lowest, highest, available = conn.execute(
        text("SELECT count(*), min(id), max(id), count(*) FILTER (WHERE status = 'available') FROM units")
    ).one()
    assert (count, lowest, highest, available) == (500, 1, 500, 500)


# ---------- the database enforces the rules ----------

def test_second_active_hold_on_same_unit_is_rejected(conn):
    insert_hold(conn, unit_id=1, buyer_id="buyer-1")  # first one is fine
    with pytest.raises(IntegrityError) as error:
        insert_hold(conn, unit_id=1, buyer_id="buyer-2")
    assert violated_constraint(error.value) == "one_active_hold_per_unit"


def test_a_non_active_hold_does_not_block_a_new_one(conn):
    # The partial index only covers status = 'active': history of expired holds is allowed.
    insert_hold(conn, unit_id=1, buyer_id="buyer-1", status="expired")
    insert_hold(conn, unit_id=1, buyer_id="buyer-2", status="active")


def test_sold_unit_without_buyer_is_rejected(conn):
    with pytest.raises(IntegrityError) as error:
        conn.execute(text("UPDATE units SET status = 'sold' WHERE id = 1"))
    assert isinstance(error.value.orig, psycopg.errors.CheckViolation)
    assert violated_constraint(error.value) == "units_state_consistent"


def test_held_unit_without_hold_is_rejected(conn):
    with pytest.raises(IntegrityError) as error:
        conn.execute(text("UPDATE units SET status = 'held' WHERE id = 1"))
    assert violated_constraint(error.value) == "units_state_consistent"


def test_same_buyer_and_idempotency_key_is_rejected(conn):
    insert_hold(conn, unit_id=1, buyer_id="buyer-1", key="abc")
    with pytest.raises(IntegrityError) as error:
        insert_hold(conn, unit_id=2, buyer_id="buyer-1", key="abc")
    assert violated_constraint(error.value) == "holds_idempotency"


def test_idempotency_key_is_per_buyer_and_optional(conn):
    insert_hold(conn, unit_id=1, buyer_id="buyer-1", key="abc")
    insert_hold(conn, unit_id=2, buyer_id="buyer-2", key="abc")  # same key, other buyer: fine
    insert_hold(conn, unit_id=3, buyer_id="buyer-1", key=None)  # no key
    insert_hold(conn, unit_id=4, buyer_id="buyer-1", key=None)  # NULLs never conflict


def test_duplicate_gateway_event_id_is_rejected_and_skipped_by_on_conflict(conn):
    insert = (
        "INSERT INTO webhook_events (gateway_event_id, event_type, payload) "
        "VALUES ('evt-1', 'payment.succeeded', CAST('{}' AS jsonb))"
    )
    conn.execute(text(insert))
    # Savepoint inside, pytest.raises outside: the error rolls the savepoint back first
    # (so the test transaction stays usable), then pytest catches it.
    with pytest.raises(IntegrityError) as error:
        with conn.begin_nested():
            conn.execute(text(insert))
    assert violated_constraint(error.value) == "webhook_events_gateway_event_id_key"

    # The intake pattern: a duplicate is silently skipped and inserts nothing.
    result = conn.execute(text(insert + " ON CONFLICT (gateway_event_id) DO NOTHING"))
    assert result.rowcount == 0


def test_duplicate_gateway_payment_id_is_rejected(conn):
    insert_hold(conn, unit_id=1)
    hold_id = conn.execute(text("SELECT id FROM holds WHERE unit_id = 1")).scalar_one()
    insert = text(
        "INSERT INTO payments (gateway_payment_id, hold_id, amount, currency) "
        "VALUES ('pay-1', :hold_id, 100.00, 'USD')"
    )
    conn.execute(insert, {"hold_id": hold_id})
    with pytest.raises(IntegrityError) as error:
        conn.execute(insert, {"hold_id": hold_id})
    assert violated_constraint(error.value) == "payments_gateway_payment_id_key"
