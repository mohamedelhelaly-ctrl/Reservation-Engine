from fastapi import FastAPI

from app.routers import health


def create_app() -> FastAPI:
    app = FastAPI(title="Launch Day Reservation Engine")
    app.include_router(health.router)
    # Later steps: startup sequence (migrations -> inbox drain -> serve -> workers).
    return app


app = create_app()
