import uuid
from datetime import datetime

from sqlalchemy import CheckConstraint, DateTime, ForeignKey, Index, Integer, Text, Uuid, text
from sqlalchemy.orm import Mapped, mapped_column

from app.models.base import Base


class Hold(Base):
    """One reservation attempt. Its id doubles as the payment reference the gateway echoes back."""

    __tablename__ = "holds"

    id: Mapped[uuid.UUID] = mapped_column(
        Uuid, primary_key=True, server_default=text("gen_random_uuid()")
    )
    unit_id: Mapped[int] = mapped_column(Integer, ForeignKey("units.id"))
    buyer_id: Mapped[str] = mapped_column(Text)
    status: Mapped[str] = mapped_column(Text, server_default="active")
    # clock_timestamp() = the database clock, never the app clock.
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=text("clock_timestamp()")
    )
    
    # No default on purpose: create_hold sets it from HOLD_DURATION_SECONDS, so the
    # duration is configured in one place only.
    expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    # Optional: the Idempotency-Key header may be absent.
    idempotency_key: Mapped[str | None] = mapped_column(Text)

    __table_args__ = (
        CheckConstraint(
            "status IN ('active', 'paid', 'expired', 'cancelled')", name="holds_status_check"
        ),
        # Database-level guarantee: at most ONE active hold per unit.
        Index(
            "one_active_hold_per_unit",
            "unit_id",
            unique=True,
            postgresql_where=text("status = 'active'"),
        ),
        # Same key from the same buyer = same hold. Rows without a key never conflict.
        Index(
            "holds_idempotency",
            "buyer_id",
            "idempotency_key",
            unique=True,
            postgresql_where=text("idempotency_key IS NOT NULL"),
        ),
        # For the expiry sweeper.
        Index("holds_active_expiry", "expires_at", postgresql_where=text("status = 'active'")),
    )
