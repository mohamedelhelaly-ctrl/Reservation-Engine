"""Payment webhooks.

Stage 1, INTAKE (record_webhook_event): store the raw gateway event in the inbox table and
commit. Nothing is decided here: no payment rows, no unit changes.
Stage 2, PROCESSING (process_event): read one stored event and apply it to holds, units
and payments in one transaction.
"""
import hashlib
import json
import math
from dataclasses import dataclass
from typing import Any

from pydantic import ValidationError
from sqlalchemy import JSON, func, select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert

from app.database import SessionLocal
from app.models import Hold, Payment, Unit, WebhookEvent
from app.schemas.webhook import WebhookPayload
from app.services import history
from app.services.errors import EventNotProcessable


@dataclass(frozen=True)
class IntakeResult:
    duplicate: bool  # True: this event id was already in the inbox, nothing was stored
    gateway_event_id: str  # the id the event is filed under (a hash id if the body had none)


def record_webhook_event(raw_body: bytes) -> IntakeResult:
    """Store one raw gateway event. Never loses a notification and never raises because
    of what the body contains: ANY bytes become exactly one row (or are recognised as a
    duplicate). The caller answers 200 only after this returns, i.e. after the commit.

    Raises only on real infrastructure trouble (e.g. the database is down). That is
    deliberate: the caller then answers 5xx and the gateway retries.

    One statement, one transaction:
      INSERT ... ON CONFLICT (gateway_event_id) DO NOTHING RETURNING id
    A returned row means "new". No row means the id was already there: a duplicate.

    If two identical events arrive at the same moment: both run the INSERT, the unique
    index lets one in, the other waits for it to commit and then does nothing. One row;
    one caller gets duplicate=False, the other duplicate=True; no error.
    First write wins: a repeated event id with a different body is ignored.
    """
    gateway_event_id, event_type, payload = _classify(raw_body)

    # `with ... session.begin()` commits when the block ends: the row is durable BEFORE
    # this function returns, so a 200 can never be sent for an event that is not stored.
    with SessionLocal() as session, session.begin():
        inserted_id = session.execute(
            pg_insert(WebhookEvent)
            .values(
                gateway_event_id=gateway_event_id,
                event_type=event_type,
                # Python None would become SQL NULL (and violate NOT NULL); JSON.NULL is JSON null.
                payload=JSON.NULL if payload is None else payload,
            )
            .on_conflict_do_nothing(index_elements=[WebhookEvent.gateway_event_id])
            .returning(WebhookEvent.id)
        ).scalar_one_or_none()

    return IntakeResult(duplicate=inserted_id is None, gateway_event_id=gateway_event_id)


def _classify(raw_body: bytes) -> tuple[str, str, Any]:
    """Turn ANY bytes into (gateway_event_id, event_type, payload) that the inbox table
    accepts. Cannot raise. The table needs a non-null unique id, a non-null type and a
    payload Postgres JSONB can hold; this guarantees all three for every input.

    * A JSON object with a usable string "event_id": filed under that id. Its payload is
      stored untouched.
    * No usable event id (missing, blank, wrong type, not an object): filed under
      "unidentified:<sha256 of the body>". The same garbage sent again gets the same id,
      so it is still deduplicated.
    * Not JSON, invalid UTF-8, or JSON that JSONB cannot hold (NaN/Infinity, NUL
      characters, lone surrogates, absurd nesting or number size): the body is kept as
      text, {"unparseable_body": "..."}, so nothing is lost. If the JSON itself parsed
      fine, its real event id and type are still used.
    Validating the actual payment fields is stage 2's job, not intake's.
    """
    # The label used when the message has no usable id of its own. sha256 turns the exact
    # bytes into a fixed fingerprint: identical bytes always give the identical label, so
    # a repeated junk message is still recognised as a duplicate.
    fallback_id = "unidentified:" + hashlib.sha256(raw_body).hexdigest()


    # What we file when the message cannot be stored as real JSON: the body as plain text,
    # so a human can still read it later. errors="replace" swaps undecodable bytes for the
    # replacement character (a question mark in a diamond) instead of raising. The NUL character is turned into the visible text
    # \x00, because Postgres text cannot hold a real NUL.
    kept_as_text = {"unparseable_body": raw_body.decode("utf-8", errors="replace").replace("\x00", "\\x00")}

    try:
        parsed = json.loads(raw_body.decode("utf-8"))
    except (ValueError, RecursionError):
        return fallback_id, "unparseable", kept_as_text

    event_id, event_type = fallback_id, "unknown"

    if isinstance(parsed, dict):
        candidate = parsed.get("event_id")
        # Accept it only if it is: a string (not a number), not empty or just spaces, and free of characters Postgres text cannot store. Otherwise keep the hash label.
        if isinstance(candidate, str) and candidate.strip() and _text_is_storable(candidate):
            event_id = candidate
        
        candidate_type = parsed.get("event_type")
        # Same checks as the id; if they fail we keep "unknown" and the message is still filed.
        if isinstance(candidate_type, str) and candidate_type.strip() and _text_is_storable(candidate_type):
            event_type = candidate_type
            
    return event_id, event_type, parsed if _jsonb_can_hold(parsed) else kept_as_text


def _text_is_storable(value: str) -> bool:
    # Postgres text cannot contain NUL, and cannot encode a lone surrogate.
    if "\x00" in value:
        return False
    try:
        value.encode("utf-8")
    except UnicodeEncodeError:
        return False
    return True


def _jsonb_can_hold(value: Any) -> bool:
    """True if Postgres JSONB can store this parsed JSON value. Walks it with an explicit
    stack (not recursion) so even a deep value cannot overflow."""
    stack = [value]
    while stack:
        item = stack.pop()
        if isinstance(item, str):
            if not _text_is_storable(item):
                return False
        elif isinstance(item, float):
            if math.isnan(item) or math.isinf(item):
                return False
        elif isinstance(item, dict):
            for key, child in item.items():
                if not _text_is_storable(key):
                    return False
                stack.append(child)
        elif isinstance(item, list):
            stack.extend(item)
    return True


@dataclass(frozen=True)
class ProcessResult:
    outcome: str  # also stored in webhook_events.processing_result


def process_event(event_id: int) -> ProcessResult:
    """Apply ONE stored webhook event (webhook_events.id) in one transaction, one commit.

    Order: lock the event row -> read which unit the hold belongs to -> lock the UNIT row
    -> decide from the CURRENT state under that lock -> write payment, hold, unit,
    history and the event's processed_at together. Either all of it happens or none.

    Built one branch of the decision table at a time. Branches not built yet raise
    NotImplementedError instead of guessing, so nothing is ever silently mishandled.

    Raises EventNotProcessable if the event is not a valid payment notification or
    names a hold that does not exist (the transaction rolls back; the event stays pending).

    If two runs happen at the same moment: see each branch; in short, the unit row lock
    serializes everything that touches one unit, exactly as in create_hold.
    """
    with SessionLocal() as session, session.begin():
        # 1. Lock the event row: nobody else can process this same event meanwhile.
        event = session.execute(
            select(WebhookEvent.event_type, WebhookEvent.payload, WebhookEvent.processed_at)
            .where(WebhookEvent.id == event_id)
            .with_for_update()
        ).one_or_none()
        if event is None:
            raise EventNotProcessable(f"no webhook event with id {event_id}")
        # Idempotency: this event was already applied (by an earlier run, or by another
        # thread that held the lock before us). Reading processed_at AFTER taking the
        # lock is what makes it safe: we see what that run committed.
        if event.processed_at is not None:
            return ProcessResult(outcome="already_processed")
        if event.event_type != "payment.succeeded":
            raise NotImplementedError("non-payment events are handled in a later branch")

        # 2. Read the payload against our documented contract. Intake stored anything;
        #    this is where "does it make sense" is decided.
        try:
            data = WebhookPayload.model_validate(event.payload)
        except ValidationError as error:
            raise EventNotProcessable(f"event {event_id} does not match the payload contract") from error

        # 3. Which unit does this hold belong to? A plain read is safe: a hold's unit_id
        #    never changes. We need it only to know WHICH unit row to lock.
        unit_id = session.execute(select(Hold.unit_id).where(Hold.id == data.hold_id)).scalar_one_or_none()
        if unit_id is None:
            raise EventNotProcessable(f"event {event_id} refers to unknown hold {data.hold_id}")

        # 4. Lock the unit row. From here until the commit, nobody else can hold, expire,
        #    sell or release this unit. Everything below is read fresh, UNDER this lock.
        unit = session.execute(
            select(Unit.status, Unit.current_hold_id).where(Unit.id == unit_id).with_for_update()
        ).one()
        hold = session.execute(
            select(Hold.status, Hold.buyer_id, (Hold.expires_at <= func.clock_timestamp()).label("expired"))
            .where(Hold.id == data.hold_id)
        ).one()

        # 5. Record that the payment exists (status 'received' = seen, not yet decided).
        #    gateway_payment_id is UNIQUE: if this payment is already recorded, nothing is
        #    inserted and no row comes back (duplicate handling is a later branch).
        payment_id = session.execute(
            pg_insert(Payment)
            .values(
                gateway_payment_id=data.payment_id,
                hold_id=data.hold_id,
                amount=data.amount,
                currency=data.currency,
            )
            .on_conflict_do_nothing(index_elements=[Payment.gateway_payment_id])
            .returning(Payment.id)
        ).scalar_one_or_none()
        if payment_id is None:
            # Branch 2, duplicate: this gateway payment is already recorded. Payment rows
            # are only ever created inside the transaction that also decides them, so an
            # existing row means the money already has its outcome. Change nothing but
            # the event itself (no history: no state changed).
            _mark_processed(session, event_id, "duplicate")
            return ProcessResult(outcome="duplicate")

        # 6. Decide. Branch 1 (normal): the hold is alive and the unit is held by it.
        hold_is_alive = hold.status == "active" and not hold.expired
        if not (hold_is_alive and unit.status == "held" and unit.current_hold_id == data.hold_id):
            raise NotImplementedError("this branch of the decision table is built in a later commit")

        reason = "paid while the hold was active"
        session.execute(
            update(Payment).where(Payment.id == payment_id).values(status="applied", outcome_reason=reason)
        )
        # Guarded UPDATEs (status = 'active'): if the row is not in the state we just read
        # under the lock, something is badly wrong; fail loudly and roll everything back.
        if session.execute(
            update(Hold).where(Hold.id == data.hold_id, Hold.status == "active").values(status="paid")
        ).rowcount != 1:
            raise RuntimeError(f"hold {data.hold_id} was not active when its payment was applied")
        session.execute(
            update(Unit)
            .where(Unit.id == unit_id)
            .values(status="sold", sold_to_buyer_id=hold.buyer_id, current_hold_id=data.hold_id)
        )

        # 7. History, same transaction. Called as history.record_event so tests can replace it.
        details = {"gateway_payment_id": data.payment_id, "amount": str(data.amount), "currency": data.currency}
        history.record_event(
            session, unit_id=unit_id, type="payment_received", hold_id=data.hold_id,
            payment_id=payment_id, details=details,
        )
        history.record_event(
            session, unit_id=unit_id, type="sale_confirmed", hold_id=data.hold_id,
            payment_id=payment_id, details={"buyer_id": hold.buyer_id, "reason": reason},
        )

        # 8. Mark the event done, in the same transaction as everything above.
        _mark_processed(session, event_id, "applied")
    return ProcessResult(outcome="applied")


def _mark_processed(session, event_id: int, result: str) -> None:
    """Close the event inside the caller's transaction (never commits by itself)."""
    session.execute(
        update(WebhookEvent)
        .where(WebhookEvent.id == event_id)
        .values(processed_at=func.clock_timestamp(), processing_result=result)
    )
