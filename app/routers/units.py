from fastapi import APIRouter, HTTPException

from app.schemas.unit import UnitHistoryResponse, UnitStatusResponse
from app.services import history, holds
from app.services.errors import UnitNotFound

router = APIRouter(prefix="/units", tags=["units"])


@router.get(
    "/{unit_id}",
    response_model=UnitStatusResponse,
    responses={404: {"description": "No unit with this id"}},
)
def get_unit(unit_id: int) -> UnitStatusResponse:
    # Plain `def`: the DB call blocks, so FastAPI runs it in a threadpool.
    try:
        return holds.get_unit_status(unit_id)
    except UnitNotFound:
        raise HTTPException(status_code=404, detail="unit not found")


@router.get(
    "/{unit_id}/history",
    response_model=UnitHistoryResponse,
    responses={404: {"description": "No unit with this id"}},
)
def get_unit_history(unit_id: int) -> UnitHistoryResponse:
    try:
        events = history.get_unit_history(unit_id)
    except UnitNotFound:
        raise HTTPException(status_code=404, detail="unit not found")
    return UnitHistoryResponse(unit_id=unit_id, events=events)
