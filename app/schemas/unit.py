from datetime import datetime
from typing import Any, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict


class UnitStatusResponse(BaseModel):
    """Public view of a unit. Deliberately small: no buyer ids and no hold ids, because
    this system has no authentication."""

    model_config = ConfigDict(from_attributes=True)

    id: int
    status: Literal["available", "held", "sold"]
    # Only present while the unit is held: when the current hold runs out.
    hold_expires_at: datetime | None


class UnitEventResponse(BaseModel):
    """One row of the append-only history, as stored."""

    model_config = ConfigDict(from_attributes=True)

    id: int  # ordering key: higher id = happened later
    type: str
    hold_id: UUID | None
    payment_id: UUID | None
    details: dict[str, Any] | None
    created_at: datetime


class UnitHistoryResponse(BaseModel):
    unit_id: int
    events: list[UnitEventResponse]  # oldest first
