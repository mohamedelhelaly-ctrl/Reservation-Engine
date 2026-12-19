from datetime import datetime
from typing import Any

from sqlalchemy import BigInteger, DateTime, Index, Integer, Text, text
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from app.models.base import Base


class WebhookEvent(Base):
    """Inbox: raw gateway messages, stored before any processing."""

    __tablename__ = "webhook_events"

    # BigInteger primary key = BIGSERIAL (auto-incrementing).
    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    # UNIQUE: intake uses ON CONFLICT DO NOTHING on this column to drop duplicates.
    gateway_event_id: Mapped[str] = mapped_column(Text, unique=True)
    event_type: Mapped[str] = mapped_column(Text)
    payload: Mapped[dict[str, Any]] = mapped_column(JSONB)  # stored untouched
    received_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=text("clock_timestamp()")
    )
    processed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))  # NULL = pending
    processing_result: Mapped[str | None] = mapped_column(Text)
    attempts: Mapped[int] = mapped_column(Integer, server_default=text("0"))
    last_error: Mapped[str | None] = mapped_column(Text)

    __table_args__ = (
        # Tiny index holding only pending events (used by the recovery worker).
        Index("webhook_events_pending", "received_at", postgresql_where=text("processed_at IS NULL")),
    )
