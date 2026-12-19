import uuid
from datetime import datetime
from decimal import Decimal

from sqlalchemy import CHAR, CheckConstraint, DateTime, ForeignKey, Index, Numeric, Text, Uuid, text
from sqlalchemy.orm import Mapped, mapped_column

from app.models.base import Base


class Payment(Base):
    """Business state of money: one row per gateway payment."""

    __tablename__ = "payments"

    id: Mapped[uuid.UUID] = mapped_column(
        Uuid, primary_key=True, server_default=text("gen_random_uuid()")
    )
    # UNIQUE: duplicate notifications about one payment cannot create two rows.
    gateway_payment_id: Mapped[str] = mapped_column(Text, unique=True)
    hold_id: Mapped[uuid.UUID] = mapped_column(Uuid, ForeignKey("holds.id"))
    amount: Mapped[Decimal] = mapped_column(Numeric(14, 2))
    currency: Mapped[str] = mapped_column(CHAR(3))
    status: Mapped[str] = mapped_column(Text, server_default="received")
    outcome_reason: Mapped[str | None] = mapped_column(Text)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=text("clock_timestamp()")
    )

    __table_args__ = (
        CheckConstraint(
            "status IN ('received', 'applied', 'refund_required', 'refunded')",
            name="payments_status_check",
        ),
        # Payments that still need attention.
        Index(
            "payments_unresolved",
            "created_at",
            postgresql_where=text("status IN ('received', 'refund_required')"),
        ),
    )
