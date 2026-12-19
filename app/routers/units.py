from fastapi import APIRouter, HTTPException

from app.schemas.hold import HoldRequest, HoldResponse
from app.schemas.unit import UnitHistoryResponse, UnitStatusResponse
from app.services import history, holds
from app.services.errors import UnitNotFound, UnitUnavailable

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


@router.post(
    "/{unit_id}/holds",
    response_model=HoldResponse,
    status_code=201,
    responses={
        404: {"description": "No unit with this id"},
        409: {"description": "The unit is already held or sold"},
    },
)
def create_hold(unit_id: int, request: HoldRequest) -> HoldResponse:
    try:
        return holds.create_hold(unit_id, request.buyer_id)
    except UnitNotFound:
        raise HTTPException(status_code=404, detail="unit not found")
    except UnitUnavailable:
        raise HTTPException(status_code=409, detail="unit is not available")
