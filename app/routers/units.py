from fastapi import APIRouter, HTTPException

from app.schemas.unit import UnitStatusResponse
from app.services import holds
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
