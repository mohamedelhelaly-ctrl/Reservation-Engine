from dataclasses import dataclass
from datetime import datetime

from sqlalchemy import func, select

from app.database import SessionLocal
from app.models import Hold, Unit
from app.services.errors import UnitNotFound


@dataclass(frozen=True)
class UnitStatus:
    id: int
    status: str  # available | held | sold
    hold_expires_at: datetime | None  # only set while the unit is really held


def get_unit_status(unit_id: int) -> UnitStatus:
    """Current availability of one unit.

    Read-only: one SELECT, no row lock (no FOR UPDATE), no commit. If a hold or
    payment transaction is running on this unit right now, we do not wait for it;
    we report the last committed state.

    Lazy expiry: a unit stored as 'held' whose hold has passed expires_at is reported
    as 'available' even though no one has cleaned the row up yet. Expiry is decided
    here, from the database clock, so correctness never depends on the sweeper.

    If two requests run this at the same moment: nothing happens between them. Both
    read, neither blocks the other. If a hold commits a millisecond after our read,
    we return the state just before it, which was true when we read it.
    """
    # The expiry comparison runs ONCE inside Postgres, against clock_timestamp(), the
    # database clock (never the app clock). The result is a single boolean, so the
    # status and hold_expires_at below cannot disagree with each other.
    statement = (
        select(
            Unit.id,
            Unit.status,
            Hold.expires_at,
            (Hold.expires_at <= func.clock_timestamp()).label("hold_expired"),
        )
        # LEFT JOIN: available and sold-before-any-hold units have no current hold to join.
        .outerjoin(Hold, Hold.id == Unit.current_hold_id)
        .where(Unit.id == unit_id)
    )

    # No commit anywhere: nothing is written. Leaving the `with` block closes the
    # session and ends its read-only transaction.
    with SessionLocal() as session:
        row = session.execute(statement).one_or_none()

    if row is None:
        raise UnitNotFound(unit_id)

    if row.status == "held" and row.hold_expired:
        return UnitStatus(id=row.id, status="available", hold_expires_at=None)
    if row.status == "held":
        return UnitStatus(id=row.id, status="held", hold_expires_at=row.expires_at)
    return UnitStatus(id=row.id, status=row.status, hold_expires_at=None)
