"""Payment webhooks.

Stage 1 (this file, so far): INTAKE. Store the raw gateway event in the inbox table and
commit. Nothing is decided here: no payment rows, no unit changes. Stage 2 (a later step)
reads the stored events and applies them.
"""
import hashlib
import json
import math
from dataclasses import dataclass
from typing import Any

from sqlalchemy import JSON
from sqlalchemy.dialects.postgresql import insert as pg_insert

from app.database import SessionLocal
from app.models import WebhookEvent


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
