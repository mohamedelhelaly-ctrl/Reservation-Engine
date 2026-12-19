import uuid

from sqlalchemy import CheckConstraint, ForeignKey, Integer, Text, Uuid
from sqlalchemy.orm import Mapped, mapped_column

from app.models.base import Base


class Unit(Base):
    """One of the 500 units for sale. This is the row that hold/confirm transactions lock."""

    __tablename__ = "units"

    # We assign ids 1..500 ourselves (seed), so no auto-increment.
    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=False)
    status: Mapped[str] = mapped_column(Text, server_default="available")

    # The hold that currently holds or bought the unit. use_alter + name: the FK is
    # created AFTER both tables exist, because holds also points back at units.
    current_hold_id: Mapped[uuid.UUID | None] = mapped_column(
        Uuid, ForeignKey("holds.id", name="units_current_hold_fk", use_alter=True) #use_alter=True: tells SQLAlchemy to create the tables without this FK, then add it afterwards
    )
    sold_to_buyer_id: Mapped[str | None] = mapped_column(Text)

    __table_args__ = (
        CheckConstraint("status IN ('available', 'held', 'sold')", name="units_status_check"),
        # Impossible states cannot be stored (e.g. a sold unit with no buyer).
        CheckConstraint(
            "(status = 'available' AND current_hold_id IS NULL     AND sold_to_buyer_id IS NULL) OR "
            "(status = 'held'      AND current_hold_id IS NOT NULL AND sold_to_buyer_id IS NULL) OR "
            "(status = 'sold'      AND sold_to_buyer_id IS NOT NULL)",
            name="units_state_consistent",
        ),
    )
