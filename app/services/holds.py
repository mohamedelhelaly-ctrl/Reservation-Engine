import logging
from dataclasses import dataclass
from datetime import datetime, timedelta
from uuid import UUID

from sqlalchemy import DateTime, func, insert, select, update
from sqlalchemy.exc import IntegrityError

from app.config import settings
from app.database import SessionLocal
from app.models import Hold, Unit
from app.services import history
from app.services.errors import IdempotencyKeyReused, UnitNotFound, UnitUnavailable

logger = logging.getLogger(__name__)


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


def _expire_active_hold(
    session, *, unit_id: int, hold_id: UUID, expires_at: datetime, detected_by: str
) -> None:
    """Mark one active hold 'expired' and record why. Shared by create_hold (lazy expiry)
    and the sweeper, so both expire a hold in exactly the same way.

    The caller must already hold the unit row lock and must change the unit row itself.
    """
    rows_changed = session.execute(
        update(Hold).where(Hold.id == hold_id, Hold.status == "active").values(status="expired")
    ).rowcount
    if rows_changed != 1:
        # A 'held' unit must point at an ACTIVE hold. Anything else is corrupted state:
        # fail loudly instead of silently repairing it.
        raise RuntimeError(f"unit {unit_id} is held by hold {hold_id}, which is not active")
    history.record_event(
        session,
        unit_id=unit_id,
        type="hold_expired",
        hold_id=hold_id,
        details={"expires_at": expires_at.isoformat(), "detected_by": detected_by},
    )


@dataclass(frozen=True)
class CreatedHold:
    id: UUID
    unit_id: int
    buyer_id: str
    status: str  # 'active' for a new hold; a replay shows the hold's current status
    expires_at: datetime
    # True when this is the ORIGINAL hold returned again because the Idempotency-Key matched.
    replayed: bool = False


def create_hold(unit_id: int, buyer_id: str, idempotency_key: str | None = None) -> CreatedHold:
    """Reserve one unit for one buyer for HOLD_DURATION_SECONDS.

    One transaction, one commit: lock the unit row, check it (expiring a stale hold if
    there is one), insert the hold, mark the unit held, write the history rows. Either
    all of it happens or none of it.

    Raises UnitNotFound (no such unit), UnitUnavailable (sold, or held by a hold that
    has not expired yet) or IdempotencyKeyReused (see below).

    Idempotency (optional): with an idempotency_key, a repeat of the same request by the
    same buyer for the same unit returns the ORIGINAL hold (replayed=True) instead of
    failing or creating a second one. The key is scoped per buyer. The same key for a
    DIFFERENT unit raises IdempotencyKeyReused. Only successful holds are remembered: a
    refused attempt stores nothing, so retrying it simply runs again. Without a key
    nothing is deduplicated.

    Lazy expiry: a unit stored as 'held' whose hold is past expires_at is available.
    This function notices that itself, marks the old hold 'expired' and writes a
    hold_expired event, all inside this same transaction, so correctness never depends
    on the sweeper having run.

    Lock-order rule for the whole codebase: every writer takes the UNIT row lock first,
    and hold rows are only modified while holding it. That is what stops two writers
    (this function, payment processing, the sweeper) from racing on a hold row.

    If two requests run this at the same moment:
      * same buyer, same key, same unit (a double submit): the unit lock serializes them.
        The first creates the hold. The second waits, then (the idempotency lookup is
        deliberately AFTER the lock) finds that committed hold and returns it.
      * same buyer, same key, two DIFFERENT units: different locks, so both lookups find
        nothing and both try to insert. The unique index holds_idempotency lets one in
        and rejects the other, which is turned into IdempotencyKeyReused.
      * same unit: both reach the SELECT ... FOR UPDATE. Postgres gives the row lock to
        one; the other WAITS right there. The winner finishes (including expiring a
        stale hold, if any) and commits, which releases the lock. The waiting request
        then re-reads the row, sees 'held' with a fresh hold and raises UnitUnavailable.
        Exactly one hold is created and a stale hold is expired exactly once.
      * different units: different rows, no waiting, fully parallel.
    If this lock were ever wrong, the unique index one_active_hold_per_unit would still
    reject the second hold. IntegrityError is deliberately NOT caught: seeing one would
    mean a bug in this function, and it should be loud.
    """
    # `with SessionLocal() as session, session.begin()`: commits when the block ends
    # normally, rolls back if anything inside raises, then closes the session.
    # This is the ONLY commit of the operation.
    with SessionLocal() as session, session.begin():

        # 1. Lock the unit row BEFORE checking it. FOR UPDATE makes every other
        #    transaction that wants this row wait until we commit or roll back.
        #    Checking first and locking later would let two buyers both see 'available'.
        unit = session.execute(
            select(Unit.status, Unit.current_hold_id).where(Unit.id == unit_id).with_for_update()
        ).one_or_none()
        if unit is None:
            raise UnitNotFound(unit_id)

        # 1b. Idempotency replay. Must come AFTER the lock (a duplicate request waits for
        #     the first one to commit, then sees its hold) and BEFORE the availability
        #     checks (the unit is by now held by the very hold we are about to return).
        if idempotency_key is not None:
            original = session.execute(
                select(Hold.id, Hold.unit_id, Hold.buyer_id, Hold.status, Hold.expires_at).where(
                    Hold.buyer_id == buyer_id, Hold.idempotency_key == idempotency_key
                )
            ).one_or_none()
            if original is not None:
                if original.unit_id != unit_id:
                    raise IdempotencyKeyReused(idempotency_key)
                return CreatedHold(
                    id=original.id,
                    unit_id=original.unit_id,
                    buyer_id=original.buyer_id,
                    status=original.status,
                    expires_at=original.expires_at,
                    replayed=True,
                )

        if unit.status == "sold":
            raise UnitUnavailable(unit_id)  # a sold unit is never released

        # 2. Lazy expiry. The unit says 'held': is that hold still alive?
        #    Deliberately a SEPARATE statement from the lock above (not a join): it runs
        #    after the lock is ours, so it sees everything the previous lock holder
        #    committed. The expiry comparison happens once, inside Postgres, against the
        #    database clock.
        if unit.status == "held":
            old_hold = session.execute(
                select(Hold.expires_at, (Hold.expires_at <= func.clock_timestamp()).label("expired"))
                .where(Hold.id == unit.current_hold_id)
            ).one()
            if not old_hold.expired:
                raise UnitUnavailable(unit_id)  # someone else's hold is still running

            # Expire it. This must happen BEFORE the new hold is inserted, otherwise the
            # one_active_hold_per_unit index would reject the insert.
            _expire_active_hold(
                session,
                unit_id=unit_id,
                hold_id=unit.current_hold_id,
                expires_at=old_hold.expires_at,
                detected_by="create_hold",
            )

        # 3. Insert the hold. expires_at = database clock now + the configured duration
        #    (never the app clock, never a hardcoded 10 minutes).
        try:
            hold = session.execute(
                insert(Hold)
                .values(
                    unit_id=unit_id,
                    buyer_id=buyer_id,
                    idempotency_key=idempotency_key,
                    expires_at=func.clock_timestamp(type_=DateTime(timezone=True))
                    + timedelta(seconds=settings.hold_duration_seconds),
                )
                .returning(Hold.id, Hold.status, Hold.expires_at)
            ).one()
        except IntegrityError as error:
            # The ONE expected database rejection: the same buyer+key reached two
            # different units at the same instant (see the docstring). Anything else,
            # e.g. one_active_hold_per_unit, would mean a bug and stays loud.
            if error.orig.diag.constraint_name == "holds_idempotency":
                raise IdempotencyKeyReused(idempotency_key) from error
            raise

        # 4. Mark the unit as held by this hold (one UPDATE, whether it was available or
        #    just taken over from an expired hold).
        session.execute(
            update(Unit).where(Unit.id == unit_id).values(status="held", current_hold_id=hold.id)
        )
        
        # 5. History, in the same transaction as the change it describes.
        #    (Called as history.record_event so tests can replace it.)
        history.record_event(
            session,
            unit_id=unit_id,
            type="hold_created",
            hold_id=hold.id,
            details={"buyer_id": buyer_id, "expires_at": hold.expires_at.isoformat()},
        )

    return CreatedHold(
        id=hold.id, unit_id=unit_id, buyer_id=buyer_id, status=hold.status, expires_at=hold.expires_at
    )


def release_stale_hold(unit_id: int) -> bool:
    """Sweeper step for ONE unit: if its hold has run out, expire it and free the unit.
    Returns True if it released the unit, False if there was nothing to do.

    Cleanup only: create_hold and the status endpoint already treat an expired hold as
    available, so nothing depends on this having run.

    One transaction, one commit. Same lock order as every writer: UNIT row first.
    SKIP LOCKED: if someone else (a buyer, a payment, another sweeper) holds the unit
    lock right now, we do not wait. They are already working on this unit; the next
    sweeper pass looks again.

    If it runs at the same moment as other work on this unit:
      * a buyer's create_hold: whoever gets the lock first expires the hold. If the buyer
        is first, the sweeper then sees a live hold and returns False; if the sweeper is
        first, the buyer then sees an available unit. Either way the hold is expired
        exactly once and the buyer is never wrongly refused.
      * another sweeper: one gets the lock and expires; the other skips, or later finds
        nothing left to do.
    """
    with SessionLocal() as session, session.begin():
        unit = session.execute(
            select(Unit.status, Unit.current_hold_id)
            .where(Unit.id == unit_id)
            .with_for_update(skip_locked=True)
        ).one_or_none()
        if unit is None:
            return False  # locked by someone else right now (or no such unit): not our turn

        # Re-check under the lock, with fresh statements: whatever made this unit a
        # candidate may have changed since the sweeper looked.
        if unit.status != "held":
            return False
        hold = session.execute(
            select(Hold.expires_at, (Hold.expires_at <= func.clock_timestamp()).label("expired"))
            .where(Hold.id == unit.current_hold_id)
        ).one()
        if not hold.expired:
            return False

        _expire_active_hold(
            session,
            unit_id=unit_id,
            hold_id=unit.current_hold_id,
            expires_at=hold.expires_at,
            detected_by="sweeper",
        )
        session.execute(
            update(Unit).where(Unit.id == unit_id).values(status="available", current_hold_id=None)
        )
        return True


def expire_stale_holds(limit: int = 100) -> int:
    """One sweeper pass: release up to `limit` units whose hold has run out, oldest first.
    Returns how many were released.

    Finding candidates is a plain read with no locks (it uses the holds_active_expiry
    index). Each unit is then released in its OWN short transaction by
    release_stale_hold, which re-checks everything under the lock. So one slow or broken
    unit never holds up the others, and a crash mid-pass leaves every unit either
    untouched or fully released.
    """
    candidates = (
        select(Hold.unit_id)
        # Join to units that really are 'held' by this hold, so an inconsistent row can
        # never fill the batch and starve the healthy ones.
        .join(Unit, Unit.current_hold_id == Hold.id)
        .where(Unit.status == "held", Hold.status == "active", Hold.expires_at <= func.clock_timestamp())
        .order_by(Hold.expires_at)
        .limit(limit)
    )
    with SessionLocal() as session:
        unit_ids = list(session.execute(candidates).scalars())

    released = 0
    for unit_id in unit_ids:
        try:
            if release_stale_hold(unit_id):
                released += 1
        except Exception:  # noqa: BLE001 - one bad unit must not stop the pass; it is logged, not hidden
            logger.exception("sweeper could not release the stale hold of unit %s", unit_id)
    return released
