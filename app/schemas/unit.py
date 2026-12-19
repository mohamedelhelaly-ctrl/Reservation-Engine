from datetime import datetime
from typing import Literal

from pydantic import BaseModel, ConfigDict


class UnitStatusResponse(BaseModel):
    """Public view of a unit. Deliberately small: no buyer ids and no hold ids, because
    this system has no authentication."""

    model_config = ConfigDict(from_attributes=True)

    id: int
    status: Literal["available", "held", "sold"]
    # Only present while the unit is held: when the current hold runs out.
    hold_expires_at: datetime | None
