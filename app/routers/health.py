from fastapi import APIRouter, HTTPException

from app.services.health import database_is_reachable

router = APIRouter()


@router.get("/health")
def health() -> dict[str, str]:
    # Plain `def` (not async): the DB call blocks, so FastAPI runs it in a
    # threadpool instead of stalling the event loop.
    if not database_is_reachable():
        raise HTTPException(status_code=503, detail="database unreachable")
    return {"status": "ok"}
