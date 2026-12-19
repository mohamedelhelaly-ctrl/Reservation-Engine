import uuid
from datetime import datetime
from typing import Any

from sqlalchemy import BigInteger, DateTime, ForeignKey, Index, Integer, Text, Uuid, text
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from app.models.base import Base


class UnitEvent(Base):
    """Append-only history shown by GET /units/{id}/history. Never updated or deleted."""

    __tablename__ = "unit_events"

    # BIGSERIAL: gives a reliable ordering (timestamps can tie).
    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    unit_id: Mapped[int] = mapped_column(Integer, ForeignKey("units.id"))
    # hold_created | hold_expired | payment_received | sale_confirmed | payment_refund_required | ...
    type: Mapped[str] = mapped_column(Text)
    hold_id: Mapped[uuid.UUID | None] = mapped_column(Uuid, ForeignKey("holds.id"))
    payment_id: Mapped[uuid.UUID | None] = mapped_column(Uuid, ForeignKey("payments.id"))
    details: Mapped[dict[str, Any] | None] = mapped_column(JSONB)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=text("clock_timestamp()")
    )

    __table_args__ = (Index("unit_events_by_unit", "unit_id", "id"),)
