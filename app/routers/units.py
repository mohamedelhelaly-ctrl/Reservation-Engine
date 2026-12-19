from typing import Annotated

from fastapi import APIRouter, Header, HTTPException, Response

from app.schemas.hold import HoldRequest, HoldResponse
from app.schemas.unit import UnitHistoryResponse, UnitStatusResponse
from app.services import history, holds
from app.services.errors import IdempotencyKeyReused, UnitNotFound, UnitUnavailable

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
        200: {"description": "Idempotent replay: the Idempotency-Key matched, the ORIGINAL hold is returned"},
        404: {"description": "No unit with this id"},
        409: {"description": "The unit is already held or sold"},
    },
)
def create_hold(
    unit_id: int,
    request: HoldRequest,
    response: Response,
    idempotency_key: Annotated[
        str | None,
        Header(
            min_length=1,
            max_length=255,
            pattern=r"^\S(.*\S)?$",  # not blank, no leading or trailing whitespace
            description=(
                "Optional. Scoped per buyer. Repeating the same request with the same key "
                "returns the original hold (200). Using the key for a different unit is a 422."
            ),
        ),
    ] = None,
) -> HoldResponse:
    try:
        hold = holds.create_hold(unit_id, request.buyer_id, idempotency_key)
    except UnitNotFound:
        raise HTTPException(status_code=404, detail="unit not found")
    except UnitUnavailable:
        raise HTTPException(status_code=409, detail="unit is not available")
    except IdempotencyKeyReused:
        raise HTTPException(status_code=422, detail="this idempotency key was already used for another unit")
    if hold.replayed:
        response.status_code = 200  # the route's default is 201 (created)
    return hold
