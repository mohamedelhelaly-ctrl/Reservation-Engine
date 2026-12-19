"""The sweeper worker: a background thread that calls holds.expire_stale_holds and nothing else.

All the business rules are tested in test_sweeper_service.py. Here we test the LOOP:
it runs, it keeps running after errors, it drains a backlog, it stops promptly, and it
is wired into the app's startup and shutdown.
"""
import threading
import time

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import text

from app.config import settings
from app.database import engine
from app.main import app
from app.services import holds
from app.workers.sweeper import Sweeper


def make_stale(unit_id: int) -> None:
    hold = holds.create_hold(unit_id, "old-buyer")
    with engine.begin() as conn:
        conn.execute(
            text("UPDATE holds SET expires_at = clock_timestamp() - interval '1 minute' WHERE id = :id"),
            {"id": hold.id},
        )


def stored_status(unit_id: int) -> str:
    with engine.connect() as conn:
        return conn.execute(text("SELECT status FROM units WHERE id = :id"), {"id": unit_id}).scalar_one()


def wait_until(condition, timeout: float = 5.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if condition():
            return True
        time.sleep(0.02)
    return False


@pytest.fixture
def sweepers():
    """Collects sweepers started by a test and always stops them, so no thread leaks."""
    started: list[Sweeper] = []
    yield started
    for sweeper in started:
        sweeper.stop()


def start_sweeper(sweepers, interval: float = 0.05, batch_size: int = 100) -> Sweeper:
    sweeper = Sweeper(interval_seconds=interval, batch_size=batch_size)
    sweepers.append(sweeper)
    sweeper.start()
    return sweeper


# ---------- one pass ----------

def test_run_once_releases_stale_holds_and_reports_how_many():
    make_stale(1)
    make_stale(2)
    holds.create_hold(3, "live-buyer")  # not stale

    assert Sweeper(interval_seconds=1, batch_size=100).run_once() == 2

    assert [stored_status(u) for u in (1, 2, 3)] == ["available", "available", "held"]


# ---------- the loop ----------

def test_the_background_thread_releases_stale_holds_as_they_appear(sweepers):
    sweeper = start_sweeper(sweepers)
    assert sweeper.is_running

    make_stale(1)  # becomes stale while the sweeper is already running

    assert wait_until(lambda: stored_status(1) == "available"), "the sweeper never released the unit"


def test_stop_ends_the_thread_promptly_even_in_a_long_wait(sweepers):
    sweeper = start_sweeper(sweepers, interval=30.0)  # it would sleep 30 s between passes
    time.sleep(0.2)  # let it finish its first pass and go to sleep

    started = time.monotonic()
    sweeper.stop()

    assert time.monotonic() - started < 2.0, "stop() waited for the sleep to finish"
    assert not sweeper.is_running


def test_a_pass_that_raises_does_not_kill_the_loop(monkeypatch, sweepers):
    calls = []

    def flaky_pass(limit):
        calls.append(limit)
        if len(calls) == 1:
            raise RuntimeError("database hiccup")
        return 0

    monkeypatch.setattr(holds, "expire_stale_holds", flaky_pass)
    sweeper = start_sweeper(sweepers, interval=0.02, batch_size=7)

    assert wait_until(lambda: len(calls) >= 3), "the loop stopped after the first error"
    assert sweeper.is_running
    assert set(calls) == {7}  # the configured batch size is passed through


def test_a_full_batch_means_run_again_immediately_not_after_the_interval(sweepers):
    for unit_id in range(1, 6):
        make_stale(unit_id)
    # Batch of 2 and a 30 s interval: if it slept between passes, 5 units would take a minute.
    start_sweeper(sweepers, interval=30.0, batch_size=2)

    assert wait_until(lambda: all(stored_status(u) == "available" for u in range(1, 6)), timeout=5.0)


def test_starting_twice_is_an_error(sweepers):
    sweeper = start_sweeper(sweepers)
    with pytest.raises(RuntimeError):
        sweeper.start()


# ---------- wired into the app ----------

def test_the_app_starts_the_sweeper_on_startup_and_stops_it_on_shutdown(monkeypatch):
    monkeypatch.setattr(settings, "sweeper_enabled", True)
    monkeypatch.setattr(settings, "sweeper_interval_seconds", 0.05)
    make_stale(1)

    with TestClient(app) as client:  # entering the context runs the app's startup
        sweeper = app.state.sweeper
        assert sweeper is not None and sweeper.is_running
        assert client.get("/health").status_code == 200  # the app serves normally meanwhile
        assert wait_until(lambda: stored_status(1) == "available")

    assert not sweeper.is_running  # leaving the context ran the app's shutdown


def test_the_sweeper_can_be_switched_off(monkeypatch):
    monkeypatch.setattr(settings, "sweeper_enabled", False)

    with TestClient(app):
        assert app.state.sweeper is None
        assert not any(t.name == "sweeper" for t in threading.enumerate())
