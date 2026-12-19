from datetime import datetime
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field


class HoldRequest(BaseModel):
    # No authentication in this system: the buyer is identified by the id in the body.
    # Whitespace is trimmed BEFORE the length check, so "   " is rejected as empty.
    model_config = ConfigDict(str_strip_whitespace=True)

    buyer_id: str = Field(min_length=1, max_length=128)


class HoldResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID  # also the payment reference the gateway will echo back
    unit_id: int
    buyer_id: str
    status: str  # 'active' for a newly created hold
    expires_at: datetime
