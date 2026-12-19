"""Shared test setup: a separate test database, migrated once, wiped between tests.

Tests that call services need COMMITTED data (a service opens its own session, so it
cannot see rows from a transaction that is later rolled back). Committing test rows
into the dev database would be unsafe, so every test run uses `<dev name>_test`.
"""
from pathlib import Path

import pytest
from alembic import command
from alembic.config import Config
from sqlalchemy import create_engine, text
from sqlalchemy.engine import make_url

# Redirect the app's settings to the test database BEFORE anything creates an engine.
# app.config only builds the settings object; app.database (engine) is imported later.
from app.config import settings

_dev_url = make_url(settings.database_url)
_test_db_name = (
    _dev_url.database if _dev_url.database.endswith("_test") else f"{_dev_url.database}_test"
)
_test_url = _dev_url.set(database=_test_db_name)
settings.database_url = _test_url.render_as_string(hide_password=False)

ALEMBIC_INI = Path(__file__).resolve().parent.parent / "alembic.ini"


def _assert_test_database() -> None:
    # Safety guard: the cleanup below deletes rows, so it must never run on the dev database.
    name = make_url(settings.database_url).database
    assert name.endswith("_test"), f"refusing to run tests against non-test database {name!r}"


def _create_test_database_if_missing() -> None:
    # CREATE DATABASE cannot run inside a transaction, hence AUTOCOMMIT.
    maintenance_url = _test_url.set(database="postgres")
    admin_engine = create_engine(maintenance_url, isolation_level="AUTOCOMMIT")
    try:
        with admin_engine.connect() as conn:
            exists = conn.execute(
                text("SELECT 1 FROM pg_database WHERE datname = :name"), {"name": _test_db_name}
            ).scalar()
            if not exists:
                conn.execute(text(f'CREATE DATABASE "{_test_db_name}"'))
    finally:
        admin_engine.dispose()


@pytest.fixture(scope="session")
def alembic_config() -> Config:
    config = Config(str(ALEMBIC_INI))
    # Absolute path, so the tests work from any working directory.
    config.set_main_option("script_location", str(ALEMBIC_INI.parent / "alembic"))
    return config


@pytest.fixture(scope="session", autouse=True)
def migrated_test_database(alembic_config):
    _assert_test_database()
    _create_test_database_if_missing()
    # Idempotent: does nothing if the test database is already at head. alembic/env.py
    # reads the URL from app.config.settings, which now points at the test database.
    command.upgrade(alembic_config, "head")


@pytest.fixture(autouse=True)
def reset_state(migrated_test_database):
    """Every test starts from the freshly seeded state: 500 available units, no other rows."""
    _assert_test_database()
    from app.database import engine

    with engine.begin() as conn:
        # Units first: they point at holds. DELETE, not TRUNCATE: TRUNCATE holds would need
        # CASCADE and wipe the seeded units. (Test-only cleanup; the app never deletes history.)
        conn.execute(
            text("UPDATE units SET status = 'available', current_hold_id = NULL, sold_to_buyer_id = NULL")
        )
        for table in ("unit_events", "payments", "holds", "webhook_events"):
            conn.execute(text(f"DELETE FROM {table}"))
    yield
