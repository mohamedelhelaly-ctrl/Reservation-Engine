from contextlib import asynccontextmanager

from fastapi import FastAPI

from app.config import settings
from app.routers import health, units, webhooks
from app.workers.sweeper import Sweeper


@asynccontextmanager
async def lifespan(app: FastAPI):
    # Startup. Order from CLAUDE.md: migrations (entrypoint) -> drain unprocessed
    # webhook_events (a later step goes HERE) -> serve HTTP -> start workers. The sweeper
    # is cleanup only, so starting it at the very end of startup is early enough.
    sweeper = None
    if settings.sweeper_enabled:
        sweeper = Sweeper(settings.sweeper_interval_seconds, settings.sweeper_batch_size)
        sweeper.start()
    app.state.sweeper = sweeper
    try:
        yield
    finally:
        # Shutdown: stop the worker. If the process is killed instead, nothing is lost:
        # each unit's release is one atomic transaction.
        if sweeper is not None:
            sweeper.stop()


def create_app() -> FastAPI:
    app = FastAPI(title="Launch Day Reservation Engine", lifespan=lifespan)
    app.include_router(health.router)
    app.include_router(units.router)
    app.include_router(webhooks.router)
    return app


app = create_app()
