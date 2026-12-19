from typing import Any
from uuid import UUID

from sqlalchemy import insert, select
from sqlalchemy.orm import Session

from app.database import SessionLocal
from app.models import Unit, UnitEvent
from app.services.errors import UnitNotFound


def get_unit_history(unit_id: int) -> list[UnitEvent]:
    """Every recorded event of one unit, oldest first.

    Read-only: plain SELECTs, no row lock, no commit.

    Ordered by id, not created_at: id is a sequence, so it gives one reliable order,
    while timestamps can tie (see docs/schema.md).

    Unknown unit -> UnitNotFound (404). A unit that exists but has no events yet
    returns an empty list: that is a normal answer, not an error.

    If two requests run this at the same moment: nothing happens between them, both
    just read. If a writer appends an event while we read, our SELECT either includes
    that row or not, never half of it. unit_events rows are never updated or deleted,
    so what we return is always a valid prefix of the true history.
    """
    unit_exists = select(Unit.id).where(Unit.id == unit_id)
    events = select(UnitEvent).where(UnitEvent.unit_id == unit_id).order_by(UnitEvent.id)

    # One session, two SELECTs. They are not one snapshot, but that cannot matter:
    # units are never deleted, so "exists" cannot become false between them.
    # Leaving the `with` block closes the session; the loaded rows stay readable
    # because the session is configured with expire_on_commit=False.
    with SessionLocal() as session:
        if session.execute(unit_exists).first() is None:
            raise UnitNotFound(unit_id)
        return list(session.execute(events).scalars())


def record_event(
    session: Session,
    *,
    unit_id: int,
    type: str,
    hold_id: UUID | None = None,
    payment_id: UUID | None = None,
    details: dict[str, Any] | None = None,
) -> None:
    """Append one row to the unit's history, inside the CALLER's transaction.

    It never commits. Every state change must write its history row in the same
    transaction as the change itself, so history cannot disagree with reality: if the
    caller rolls back, this row disappears with the change it describes.
    """
    session.execute(
        insert(UnitEvent).values(
            unit_id=unit_id, type=type, hold_id=hold_id, payment_id=payment_id, details=details
        )
    )
