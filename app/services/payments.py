"""Payment webhooks.

Stage 1, INTAKE (record_webhook_event): store the raw gateway event in the inbox table and
commit. Nothing is decided here: no payment rows, no unit changes.
Stage 2, PROCESSING (process_event): read one stored event and apply it to holds, units
and payments in one transaction.
"""
import hashlib
import json
import logging
import math
from dataclasses import dataclass
from typing import Any

from pydantic import ValidationError
from sqlalchemy import JSON, func, select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert

from app.config import settings
from app.database import SessionLocal
from app.models import Hold, Payment, Unit, WebhookEvent
from app.schemas.webhook import WebhookPayload
from app.services import history, holds
from app.services.errors import EventNotProcessable

logger = logging.getLogger(__name__)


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

# Branches:
# 1. Hold still active and holding the unit
#    -> Hold paid, unit sold, payment applied

# 2. Hold already paid (duplicate)
#    -> Do nothing

# 3. Hold expired, unit still available
#    -> Honour it: unit sold, payment applied, reason recorded

# 4. Hold expired, unit taken or sold by someone else
#    -> Payment refund_required, reason recorded
def process_event(event_id: int, *, skip_locked: bool = False) -> ProcessResult:
    """Apply ONE stored webhook event (webhook_events.id) in one transaction, one commit.

    Order: lock the event row -> read which unit the hold belongs to -> lock the UNIT row
    -> decide from the CURRENT state under that lock -> write payment, hold, unit,
    history and the event's processed_at together. Either all of it happens or none.

    Outcomes (also stored in webhook_events.processing_result):
      applied            hold was active: unit sold, payment applied
      applied_late       hold had expired but the unit was still free: honoured
      refund_required    unit taken or sold to someone else, or the hold was already paid
                         by a different payment: payment recorded with a reason
      duplicate          this gateway payment is already recorded: nothing changes
      already_processed  this event was processed before: nothing changes
      ignored            not a payment.succeeded event: nothing changes
      skipped            only with skip_locked=True: another worker has this event locked

    skip_locked=True is for the background workers: instead of waiting for an event that
    another worker is processing, return "skipped" at once and move on. (It also returns
    "skipped" for an id that does not exist; workers only pass ids they just read.)

    Raises EventNotProcessable if the event does not exist, is a payment that breaks
    our payload contract, or names a hold that does not exist. The transaction rolls
    back and the event stays pending, untouched.

    If two runs happen at the same moment: the event row lock serializes runs of the same
    event, and the unit row lock serializes everything that touches one unit (a late
    payment, a new buyer, a second payment, the sweeper), exactly as in create_hold.
    """
    with SessionLocal() as session, session.begin():
        # 1. Fetch Payment Event
        event = session.execute(
            select(WebhookEvent.event_type, WebhookEvent.payload, WebhookEvent.processed_at)
            .where(WebhookEvent.id == event_id)
            .with_for_update(skip_locked=skip_locked)
        ).one_or_none()
        if event is None:
            if skip_locked:
                return ProcessResult(outcome="skipped")  # locked by another worker: not our turn
            raise EventNotProcessable(f"no webhook event with id {event_id}")
        
        if event.processed_at is not None:
            return ProcessResult(outcome="already_processed")

        
        # Only payment.succeeded changes anything. Any other event type (payment.failed, garbage that intake filed as 'unparseable'...) is closed as ignored, so it never fails forever.
        if event.event_type != "payment.succeeded":
            _mark_processed(session, event_id, "ignored")
            return ProcessResult(outcome="ignored")



        # 2. Validate Payment Event Payload. The gateway's payload is not trusted: it could be incorrect
        try:
            data = WebhookPayload.model_validate(event.payload)
        except ValidationError as error:
            raise EventNotProcessable(f"event {event_id} does not match the payload contract") from error


        

        # 3. Find unit ID that belongs to this payment event's hold. If the hold does not exist, the event is not processable
        unit_id = session.execute(select(Hold.unit_id).where(Hold.id == data.hold_id)).scalar_one_or_none()
        if unit_id is None:
            raise EventNotProcessable(f"event {event_id} refers to unknown hold {data.hold_id}")


        

        # 4. Find Unit and Hold rows, locking the unit row so nobody else can change it while we decide.
        unit = session.execute(
            select(Unit.status, Unit.current_hold_id).where(Unit.id == unit_id).with_for_update()
        ).one()
        hold = session.execute(
            select(Hold.status, Hold.buyer_id, (Hold.expires_at <= func.clock_timestamp()).label("expired"))
            .where(Hold.id == data.hold_id)
        ).one()

        # 5. Insert Payment in Database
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
            # Branch 2, Duplicate: the gateway sent the same payment notification again. The hold and unit are already in the state they should be, so we do nothing but mark the event processed.
            _mark_processed(session, event_id, "duplicate")
            return ProcessResult(outcome="duplicate")


        # 6. Decide what to do, using the state we just read under the unit lock.
        #    A hold counts as expired if its status is 'expired' OR it is still 'active' but past expires_at. We never wait for the sweeper to say so.
        if hold.status == "active":
            # An active hold must be the one its unit points at. If not, the data is corrupted: stop and change nothing.
            if not (unit.status == "held" and unit.current_hold_id == data.hold_id):
                raise RuntimeError(f"active hold {data.hold_id} is not the current hold of unit {unit_id}")
            if hold.expired:
                # Table row 3: the payment is late, but nobody else took the unit and the sweeper has not released it yet. Honour it.
                reason = "paid after the hold expired; the unit was still free"
                outcome = "applied_late"
            else:
                # Table row 1: the normal case. The hold is still alive and holds the unit.
                reason = "paid while the hold was active"
                outcome = "applied"

        
        elif hold.status == "expired":
            if unit.status == "available":
                # Table row 3: the payment is late, but the unit was released and nobody took it. Honour it.
                reason = "paid after the hold expired; the unit was still free"
                outcome = "applied_late"
            elif unit.status == "held" and unit.current_hold_id != data.hold_id:
                # Someone else holds the unit. Check whether their hold has also run out.
                other = session.execute(
                    select(Hold.expires_at, (Hold.expires_at <= func.clock_timestamp()).label("expired"))
                    .where(Hold.id == unit.current_hold_id)
                ).one()
                if other.expired:
                    # Table row 3: their hold ran out too, so it no longer protects the unit. Expire it the same way the sweeper does, then honour this payment.
                    holds._expire_active_hold(
                        session, unit_id=unit_id, hold_id=unit.current_hold_id,
                        expires_at=other.expires_at, detected_by="payment",
                    )
                    reason = "paid after the hold expired; the unit was still free"
                    outcome = "applied_late"
                else:
                    # Table row 4: the other buyer's hold is still alive. We never cancel it, so this payment cannot get the unit.
                    reason = "paid after the hold expired; the unit is held by another buyer"
                    outcome = "refund_required"
            elif unit.status == "held":
                # The unit is held by this same expired hold. Impossible: expiring a hold always frees its unit in the same transaction. The data is corrupted, so stop.
                raise RuntimeError(f"expired hold {data.hold_id} is still the current hold of unit {unit_id}")
            else:
                # Table row 4: the unit was sold to someone else.
                reason = "paid after the hold expired; the unit was sold to another buyer"
                outcome = "refund_required"
        elif hold.status == "paid":
            # Table row 2 is the SAME payment repeated (step 5 already handled it). This is a DIFFERENT payment for a hold that is already paid, so the buyer paid twice. The money needs an outcome: refund_required.
            if not (unit.status == "sold" and unit.current_hold_id == data.hold_id):
                # A paid hold must own a sold unit. If not, the data is corrupted: stop and change nothing.
                raise RuntimeError(f"paid hold {data.hold_id} is not the sold hold of unit {unit_id}")
            reason = "the hold was already paid by another payment"
            outcome = "refund_required"
        else:
            # 'cancelled': nothing in the system sets it, so reaching it means corrupted data. Stop and change nothing.
            raise RuntimeError(f"hold {data.hold_id} has unexpected status {hold.status!r}")

        # 7. Write the history row saying the payment arrived. It is written whatever the decision, in the same transaction (through history.record_event so tests can replace it).
        details = {"gateway_payment_id": data.payment_id, "amount": str(data.amount), "currency": data.currency}
        history.record_event(
            session, unit_id=unit_id, type="payment_received", hold_id=data.hold_id,
            payment_id=payment_id, details=details,
        )

        if outcome == "refund_required":
            # 8. We cannot give this buyer the unit. Record the payment as refund_required with the reason. The hold and the unit stay exactly as they are.
            session.execute(
                update(Payment).where(Payment.id == payment_id).values(status="refund_required", outcome_reason=reason)
            )
            history.record_event(
                session, unit_id=unit_id, type="payment_refund_required", hold_id=data.hold_id,
                payment_id=payment_id, details={"reason": reason},
            )
        else:
            # 8. Apply the decision: payment applied, hold paid, unit sold.
            session.execute(
                update(Payment).where(Payment.id == payment_id).values(status="applied", outcome_reason=reason)
            )
            # The hold must still have the status we read in step 4. If not, something changed behind our back: stop and roll everything back.
            if session.execute(
                update(Hold).where(Hold.id == data.hold_id, Hold.status == hold.status).values(status="paid")
            ).rowcount != 1:
                raise RuntimeError(f"hold {data.hold_id} changed while its payment was being applied")
            session.execute(
                update(Unit)
                .where(Unit.id == unit_id)
                .values(status="sold", sold_to_buyer_id=hold.buyer_id, current_hold_id=data.hold_id)
            )
            history.record_event(
                session, unit_id=unit_id, type="sale_confirmed", hold_id=data.hold_id,
                payment_id=payment_id, details={"buyer_id": hold.buyer_id, "reason": reason},
            )

        # 9. Mark the event as processed. Everything above commits together when this block ends.
        _mark_processed(session, event_id, outcome)
    return ProcessResult(outcome=outcome)


def _mark_processed(session, event_id: int, result: str) -> None:
    """Close the event inside the caller's transaction (never commits by itself)."""
    session.execute(
        update(WebhookEvent)
        .where(WebhookEvent.id == event_id)
        .values(processed_at=func.clock_timestamp(), processing_result=result)
    )


@dataclass(frozen=True)
class InboxPass:
    processed: int  # events this pass applied (any outcome: applied, refund_required, duplicate, ignored...)
    failed: int  # events that raised; each got an attempt and a last_error recorded
    skipped: int  # events not ours to do: another worker has them locked, or already finished them


def record_event_failure(event_id: int, error: Exception) -> int | None:
    """Remember that processing this event failed: attempts + 1 and the error text.

    One UPDATE in its OWN transaction, on purpose: the transaction that failed has rolled
    back, and it would have taken any bookkeeping with it. Returns the new attempt count,
    or None if the event was processed in the meantime (then there is nothing to record).

    If two workers record a failure for the same event at the same moment, the row lock
    makes the second UPDATE wait for the first, so both attempts are counted.
    """
    # Keep the text storable: cut it, drop NUL, replace characters that cannot be encoded.
    message = f"{type(error).__name__}: {error}".replace("\x00", "")[:1000]
    message = message.encode("utf-8", "replace").decode("utf-8")

    with SessionLocal() as session, session.begin():
        attempts = session.execute(
            update(WebhookEvent)
            .where(WebhookEvent.id == event_id, WebhookEvent.processed_at.is_(None))
            .values(attempts=WebhookEvent.attempts + 1, last_error=message)
            .returning(WebhookEvent.attempts)
        ).scalar_one_or_none()

    if attempts is not None and attempts >= settings.inbox_max_attempts:
        logger.error(
            "webhook event %s failed %d times, giving up (it stays in the inbox, pending, with last_error): %s",
            event_id, attempts, message,
        )
    elif attempts is not None:
        logger.warning("webhook event %s failed (attempt %d of %d): %s", event_id, attempts, settings.inbox_max_attempts, message)
    return attempts


def process_pending_events(limit: int | None = None) -> InboxPass:
    """One pass of the inbox worker: apply up to `limit` pending events, oldest first.

    1. Read the ids to work on (a plain read, no locks). An event with too many failed
       attempts is not picked any more: it stays in the table, pending, with last_error.
    2. Process each in its OWN transaction (process_event). If one raises, record the
       failure and go on with the next, so one bad event never blocks the queue.
       If recording the failure itself fails (the database is gone), that error is raised:
       nothing is swallowed.

    If two workers (or a worker and the startup drain) run this at the same moment: they
    may pick the same ids, but process_event(skip_locked=True) makes the second one skip
    an event the first is processing, and an event already finished is not applied again.
    A skipped event is simply picked up by the next pass if it is still pending.
    """
    limit = settings.inbox_batch_size if limit is None else limit
    candidates = (
        select(WebhookEvent.id)
        .where(WebhookEvent.processed_at.is_(None), WebhookEvent.attempts < settings.inbox_max_attempts)
        .order_by(WebhookEvent.received_at, WebhookEvent.id)
        .limit(limit)
    )
    with SessionLocal() as session:
        event_ids = list(session.execute(candidates).scalars())

    processed = failed = skipped = 0
    for event_id in event_ids:
        try:
            result = process_event(event_id, skip_locked=True)
        except Exception as error:  # noqa: BLE001 - any failure is recorded on the event, never hidden
            record_event_failure(event_id, error)
            failed += 1
            continue
        if result.outcome in ("skipped", "already_processed"):
            skipped += 1
        else:
            processed += 1
    return InboxPass(processed=processed, failed=failed, skipped=skipped)


def drain_inbox() -> int:
    """Apply every pending event before the app starts serving. Returns how many were applied.

    Repeats process_pending_events until a pass has nothing left to do. It always ends:
    each pass either finishes events or adds an attempt to the failing ones (and those stop
    being picked after inbox_max_attempts); a pass that did neither stops the loop.
    """
    total = 0
    while True:
        result = process_pending_events(settings.inbox_batch_size)
        total += result.processed
        if result.processed == 0 and result.failed == 0:
            break
    logger.info("inbox drained: %d event(s) applied", total)
    return total
