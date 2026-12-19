from datetime import datetime
from decimal import Decimal
from typing import Literal
from uuid import UUID

from pydantic import BaseModel, Field


class WebhookPayload(BaseModel):
    """The event shape this service expects from the payment gateway.

    The brief does not define one, so this is our documented contract. It is NOT used to
    reject requests at intake (a rejected body would be a lost payment notification);
    it documents the shape in OpenAPI and is what stage 2 validates stored events against.
    """

    event_id: str = Field(min_length=1, description="Gateway's unique id for this notification. Duplicates are ignored.")
    event_type: str = Field(description="e.g. 'payment.succeeded'")
    payment_id: str = Field(min_length=1, description="Gateway's id for the payment. Unique per payment.")
    hold_id: UUID = Field(description="Our hold id, echoed back by the gateway as the payment reference.")
    amount: Decimal = Field(
        gt=0, max_digits=14, decimal_places=2,  # the payments column is NUMERIC(14,2); more would be silently rounded
        description="Amount paid, as a decimal string, e.g. '100.00'.",
    )
    currency: str = Field(min_length=3, max_length=3, description="ISO 4217 code, e.g. 'USD'.")
    paid_at: datetime = Field(description="Gateway's timestamp. Stored, never used for decisions.")


class WebhookIntakeResponse(BaseModel):
    status: Literal["received", "duplicate"]
