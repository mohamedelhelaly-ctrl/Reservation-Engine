import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI
from starlette.concurrency import run_in_threadpool

from app.config import settings
from app.routers import health, units, webhooks
from app.services import payments
from app.workers.inbox import InboxWorker
from app.workers.sweeper import Sweeper

# Without this, INFO logs (the drain, the workers) are invisible. Only matters when the
# app is started by uvicorn: if logging is already configured, this does nothing.
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s [%(name)s] %(message)s")
logger = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI):
    # Startup order (CLAUDE.md): migrations (docker-entrypoint.sh, before this runs)
    # -> 1. drain the inbox -> 2. accept HTTP -> 3. start the workers.
    # Uvicorn opens the port only AFTER this function reaches `yield`, so step 1 is
    # finished before the first request is served.

    # 1. Apply every webhook event that was stored but not processed (the service was
    #    killed or restarted). It is blocking database work, so it goes to a thread:
    #    running it directly would freeze the event loop. If it raises (database trouble),
    #    startup fails, the container exits and `restart: unless-stopped` tries again.
    #    We never serve with an inbox we could not read.
    applied = await run_in_threadpool(payments.drain_inbox)
    logger.info("startup: inbox drained, %d event(s) applied", applied)

    # 3. Workers start last. They are cleanup and keep-up loops: correctness does not
    #    depend on them (the drain and lazy expiry already made the state right).
    inbox_worker = None
    if settings.inbox_worker_enabled:
        inbox_worker = InboxWorker(settings.inbox_interval_seconds, settings.inbox_batch_size)
        inbox_worker.start()
    app.state.inbox_worker = inbox_worker

    sweeper = None
    if settings.sweeper_enabled:
        sweeper = Sweeper(settings.sweeper_interval_seconds, settings.sweeper_batch_size)
        sweeper.start()
    app.state.sweeper = sweeper
    try:
        yield
    finally:
        # Shutdown: stop the workers. If the process is killed instead, nothing is lost:
        # each event and each unit release is one atomic transaction, and the next
        # startup drains whatever was left pending.
        if inbox_worker is not None:
            inbox_worker.stop()
        if sweeper is not None:
            sweeper.stop()


def create_app() -> FastAPI:
    app = FastAPI(title="Launch Day Reservation Engine", lifespan=lifespan)
    app.include_router(health.router)
    app.include_router(units.router)
    app.include_router(webhooks.router)
    return app


app = create_app()
