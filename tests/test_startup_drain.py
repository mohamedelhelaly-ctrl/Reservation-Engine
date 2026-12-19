"""Startup order (CLAUDE.md): migrations -> drain the inbox -> accept HTTP -> start workers.

Entering `with TestClient(app)` runs the app's startup and leaving it runs the shutdown.
Uvicorn only opens the port after startup returns, so "done by the end of startup" means
"done before the first request is served".
(Migrations run in docker-entrypoint.sh before the app starts; the tests' conftest does the same.)
"""
import asyncio
import threading

import pytest
from fastapi.testclient import TestClient

from helpers import event_state, make_event, make_poison_event, scalar
from app.config import settings
from app.main import app
from app.services import holds, payments
from app.workers.inbox import InboxWorker
from app.workers.sweeper import Sweeper


@pytest.fixture(autouse=True)
def no_background_workers(monkeypatch):
    """By default no worker runs, so a test sees only what the startup drain itself did."""
    monkeypatch.setattr(settings, "inbox_worker_enabled", False)
    monkeypatch.setattr(settings, "sweeper_enabled", False)


def unit_status(unit_id: int) -> str:
    return scalar("SELECT status FROM units WHERE id = :id", id=unit_id)


def paid_events(count: int) -> list[int]:
    event_ids = []
    for unit_id in range(1, count + 1):
        hold = holds.create_hold(unit_id, f"buyer-{unit_id}")
        event_ids.append(make_event(hold.id, event_id=f"evt-{unit_id}", payment_id=f"pay-{unit_id}"))
    return event_ids


def background_thread_names() -> set[str]:
    return {t.name for t in threading.enumerate() if t.name in ("inbox-worker", "sweeper")}


# ---------- the drain ----------

def test_events_stored_before_startup_are_applied_before_the_app_serves():
    paid_events(5)  # the state the service would find after a crash: stored, not processed

    with TestClient(app) as client:
        # Startup is over, so this is "the first moment a request could be served".
        assert [unit_status(u) for u in range(1, 6)] == ["sold"] * 5
        assert scalar("SELECT count(*) FROM webhook_events WHERE processed_at IS NULL") == 0
        assert client.get("/health").status_code == 200


def test_a_backlog_larger_than_one_batch_is_fully_drained(monkeypatch):
    monkeypatch.setattr(settings, "inbox_batch_size", 2)  # the drain must repeat passes
    paid_events(7)

    with TestClient(app):
        assert scalar("SELECT count(*) FROM webhook_events WHERE processed_at IS NULL") == 0
        assert scalar("SELECT count(*) FROM units WHERE status = 'sold'") == 7


def test_a_poison_event_does_not_block_startup(monkeypatch):
    monkeypatch.setattr(settings, "inbox_max_attempts", 2)
    poison = make_poison_event()
    paid_events(2)

    with TestClient(app) as client:
        assert client.get("/health").status_code == 200
        assert [unit_status(1), unit_status(2)] == ["sold", "sold"]  # the good events were applied
        state = event_state(poison)
        assert state.processed_at is None and state.attempts == 2  # kept, visible, given up on
        assert state.last_error


def test_startup_with_an_empty_inbox_just_works():
    with TestClient(app) as client:
        assert client.get("/health").status_code == 200


def test_the_drain_does_not_run_on_the_event_loop(monkeypatch):
    seen = {}
    real_drain = payments.drain_inbox

    def spy_drain():
        try:
            asyncio.get_running_loop()
            seen["on_event_loop"] = True  # a blocking DB call here would freeze the whole server
        except RuntimeError:
            seen["on_event_loop"] = False
        return real_drain()

    monkeypatch.setattr(payments, "drain_inbox", spy_drain)

    with TestClient(app):
        pass

    assert seen == {"on_event_loop": False}


# ---------- order ----------

def test_the_drain_finishes_before_either_worker_starts(monkeypatch):
    monkeypatch.setattr(settings, "inbox_worker_enabled", True)
    monkeypatch.setattr(settings, "sweeper_enabled", True)
    order = []
    real_drain = payments.drain_inbox

    def spy_drain():
        order.append("drain start")
        result = real_drain()
        order.append("drain end")
        return result

    monkeypatch.setattr(payments, "drain_inbox", spy_drain)
    monkeypatch.setattr(InboxWorker, "start", lambda self: order.append("inbox worker start"))
    monkeypatch.setattr(Sweeper, "start", lambda self: order.append("sweeper start"))
    monkeypatch.setattr(InboxWorker, "stop", lambda self, timeout=10.0: None)
    monkeypatch.setattr(Sweeper, "stop", lambda self, timeout=10.0: None)

    with TestClient(app):
        pass

    assert order[:2] == ["drain start", "drain end"]
    assert sorted(order[2:]) == ["inbox worker start", "sweeper start"]


def test_a_failing_drain_aborts_startup_and_starts_no_worker(monkeypatch):
    monkeypatch.setattr(settings, "inbox_worker_enabled", True)
    monkeypatch.setattr(settings, "sweeper_enabled", True)

    def broken_drain():
        raise ConnectionError("database unreachable")

    monkeypatch.setattr(payments, "drain_inbox", broken_drain)

    with pytest.raises(ConnectionError):
        with TestClient(app):
            pytest.fail("the app must not serve when the inbox could not be drained")

    assert background_thread_names() == set()


# ---------- the workers ----------

def test_the_inbox_worker_runs_after_startup_and_stops_on_shutdown(monkeypatch):
    monkeypatch.setattr(settings, "inbox_worker_enabled", True)
    monkeypatch.setattr(settings, "inbox_interval_seconds", 0.05)

    with TestClient(app):
        worker = app.state.inbox_worker
        assert worker is not None and worker.is_running

        hold = holds.create_hold(1, "late-buyer")  # a webhook arriving while the app is up
        make_event(hold.id)
        deadline_ok = False
        for _ in range(200):
            if unit_status(1) == "sold":
                deadline_ok = True
                break
            threading.Event().wait(0.02)
        assert deadline_ok, "the running worker never applied the new event"

    assert not worker.is_running  # leaving the context ran the shutdown


def test_both_workers_are_stopped_on_shutdown(monkeypatch):
    monkeypatch.setattr(settings, "inbox_worker_enabled", True)
    monkeypatch.setattr(settings, "sweeper_enabled", True)

    with TestClient(app):
        assert background_thread_names() == {"inbox-worker", "sweeper"}

    assert background_thread_names() == set()


def test_the_inbox_worker_can_be_switched_off():
    with TestClient(app):  # the autouse fixture already switched it off
        assert app.state.inbox_worker is None
        assert "inbox-worker" not in background_thread_names()
