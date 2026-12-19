"""process_event: stage 2 of webhooks. Applies ONE stored event to holds, units and
payments in a single transaction, following the payment decision table.

Events are created through the real intake
(record_webhook_event) and holds through the real create_hold, so these tests exercise
the same data the running system produces.
"""
import json
import threading
import time
from concurrent.futures import ThreadPoolExecutor

import pytest
from sqlalchemy import text

from app.database import engine
from app.services import history, holds, payments
from app.services.errors import EventNotProcessable, UnitUnavailable


def scalar(sql: str, **params):
    with engine.connect() as conn:
        return conn.execute(text(sql), params).scalar_one()


def one_row(sql: str, **params):
    with engine.connect() as conn:
        return conn.execute(text(sql), params).one()


def make_event(hold_id, *, event_id="evt-1", payment_id="pay-1", amount="100.00", currency="USD", **extra) -> int:
    """Store a payment.succeeded event through the real intake; return webhook_events.id."""
    body = {
        "event_id": event_id,
        "event_type": "payment.succeeded",
        "payment_id": payment_id,
        "hold_id": str(hold_id),
        "amount": amount,
        "currency": currency,
        "paid_at": "2026-12-19T10:00:00Z",
    }
    body.update(extra)
    payments.record_webhook_event(json.dumps(body).encode())
    return scalar("SELECT id FROM webhook_events WHERE gateway_event_id = :e", e=event_id)


def event_types(unit_id: int) -> list[str]:
    return [e.type for e in history.get_unit_history(unit_id)]


# ---------- branch 1: normal (hold active, unit held by it) ----------

def test_a_payment_for_an_active_hold_sells_the_unit():
    hold = holds.create_hold(1, "buyer-a")
    event_id = make_event(hold.id)

    result = payments.process_event(event_id)

    assert result.outcome == "applied"
    assert scalar("SELECT status FROM holds WHERE id = :id", id=hold.id) == "paid"
    unit = one_row("SELECT status, current_hold_id, sold_to_buyer_id FROM units WHERE id = 1")
    assert (unit.status, unit.current_hold_id, unit.sold_to_buyer_id) == ("sold", hold.id, "buyer-a")


def test_the_payment_row_records_what_the_gateway_said_and_the_outcome():
    hold = holds.create_hold(1, "buyer-a")
    payments.process_event(make_event(hold.id, payment_id="pay-77", amount="100.10", currency="EUR"))

    payment = one_row("SELECT gateway_payment_id, hold_id, amount, currency, status, outcome_reason FROM payments")
    assert (payment.gateway_payment_id, payment.hold_id) == ("pay-77", hold.id)
    assert (str(payment.amount), payment.currency) == ("100.10", "EUR")
    assert payment.status == "applied"
    assert payment.outcome_reason  # every outcome says why


def test_the_event_is_marked_processed_with_its_result():
    hold = holds.create_hold(1, "buyer-a")
    event_id = make_event(hold.id)

    payments.process_event(event_id)

    row = one_row("SELECT processed_at, processing_result FROM webhook_events WHERE id = :id", id=event_id)
    assert row.processed_at is not None
    assert row.processing_result == "applied"


def test_history_records_the_payment_and_the_sale_in_order():
    hold = holds.create_hold(1, "buyer-a")
    payments.process_event(make_event(hold.id))

    assert event_types(1) == ["hold_created", "payment_received", "sale_confirmed"]
    payment_id = scalar("SELECT id FROM payments")
    received, sale = history.get_unit_history(1)[1:]
    assert (received.hold_id, received.payment_id) == (hold.id, payment_id)
    assert (sale.hold_id, sale.payment_id) == (hold.id, payment_id)


def test_only_the_paid_unit_changes():
    hold = holds.create_hold(1, "buyer-a")
    holds.create_hold(2, "buyer-b")

    payments.process_event(make_event(hold.id))

    assert scalar("SELECT status FROM units WHERE id = 2") == "held"
    assert scalar("SELECT count(*) FROM units WHERE status = 'sold'") == 1


def test_everything_is_applied_or_nothing_is(monkeypatch):
    hold = holds.create_hold(1, "buyer-a")
    event_id = make_event(hold.id)
    real_record_event = history.record_event

    def fail_on_sale(session, **kwargs):
        if kwargs["type"] == "sale_confirmed":
            raise RuntimeError("history write failed")
        return real_record_event(session, **kwargs)  # payment_received goes through

    monkeypatch.setattr(history, "record_event", fail_on_sale)

    with pytest.raises(RuntimeError, match="history write failed"):
        payments.process_event(event_id)

    # The payment row, the hold, the unit and payment_received were written inside the
    # transaction: all of them must be rolled back, and the event must stay pending.
    assert scalar("SELECT count(*) FROM payments") == 0
    assert scalar("SELECT status FROM holds WHERE id = :id", id=hold.id) == "active"
    assert scalar("SELECT status FROM units WHERE id = 1") == "held"
    assert event_types(1) == ["hold_created"]
    assert scalar("SELECT processed_at FROM webhook_events WHERE id = :id", id=event_id) is None


# ---------- branch 2: duplicates (no-op) ----------

def snapshot():
    """Everything a duplicate must leave exactly as it was."""
    with engine.connect() as conn:
        return (
            conn.execute(text("SELECT id, status, current_hold_id, sold_to_buyer_id FROM units ORDER BY id")).all(),
            conn.execute(text("SELECT id, status FROM holds ORDER BY created_at, id")).all(),
            conn.execute(text("SELECT id, gateway_payment_id, status, outcome_reason FROM payments ORDER BY id")).all(),
            conn.execute(text("SELECT id, unit_id, type, payment_id FROM unit_events ORDER BY id")).all(),
        )


def test_processing_the_same_event_twice_changes_nothing_the_second_time():
    hold = holds.create_hold(1, "buyer-a")
    event_id = make_event(hold.id)
    assert payments.process_event(event_id).outcome == "applied"
    before = snapshot()

    result = payments.process_event(event_id)

    assert result.outcome == "already_processed"
    assert snapshot() == before


def test_a_new_event_about_an_already_recorded_payment_is_a_no_op():
    # The gateway re-sends the same payment under a NEW event id.
    hold = holds.create_hold(1, "buyer-a")
    payments.process_event(make_event(hold.id, event_id="evt-1", payment_id="pay-1"))
    before = snapshot()

    second_event = make_event(hold.id, event_id="evt-2", payment_id="pay-1")
    result = payments.process_event(second_event)

    assert result.outcome == "duplicate"
    assert snapshot() == before  # no second payment, no second history rows, unit still sold once
    row = one_row("SELECT processed_at, processing_result FROM webhook_events WHERE id = :id", id=second_event)
    assert (row.processed_at is not None, row.processing_result) == (True, "duplicate")


def test_20_threads_processing_one_event_apply_it_exactly_once():
    hold = holds.create_hold(1, "buyer-a")
    event_id = make_event(hold.id)
    barrier = threading.Barrier(20)

    def run(_):
        barrier.wait()
        return payments.process_event(event_id).outcome

    with ThreadPoolExecutor(max_workers=20) as pool:
        outcomes = list(pool.map(run, range(20)))

    assert outcomes.count("applied") == 1
    assert outcomes.count("already_processed") == 19
    assert scalar("SELECT count(*) FROM payments") == 1
    assert event_types(1) == ["hold_created", "payment_received", "sale_confirmed"]


def test_two_events_for_one_payment_at_the_same_moment_make_one_payment():
    hold = holds.create_hold(1, "buyer-a")
    first = make_event(hold.id, event_id="evt-1", payment_id="pay-1")
    second = make_event(hold.id, event_id="evt-2", payment_id="pay-1")
    barrier = threading.Barrier(2)

    def run(event_id):
        barrier.wait()
        return payments.process_event(event_id).outcome

    with ThreadPoolExecutor(max_workers=2) as pool:
        outcomes = sorted(pool.map(run, [first, second]))

    assert outcomes == ["applied", "duplicate"]
    assert scalar("SELECT count(*) FROM payments") == 1
    assert scalar("SELECT count(*) FROM units WHERE status = 'sold'") == 1
    assert event_types(1) == ["hold_created", "payment_received", "sale_confirmed"]


# ---------- branch 3: late payment, the unit is still free (honour it) ----------

def make_stale(hold_id) -> None:
    """Pretend the hold's time ran out a minute ago (the row still says 'active')."""
    with engine.begin() as conn:
        conn.execute(
            text("UPDATE holds SET expires_at = clock_timestamp() - interval '1 minute' WHERE id = :id"),
            {"id": hold_id},
        )


def assert_sold_to_buyer_a(hold_id, outcome):
    assert outcome == "applied_late"
    assert scalar("SELECT status FROM holds WHERE id = :id", id=hold_id) == "paid"
    unit = one_row("SELECT status, current_hold_id, sold_to_buyer_id FROM units WHERE id = 1")
    assert (unit.status, unit.current_hold_id, unit.sold_to_buyer_id) == ("sold", hold_id, "buyer-a")
    payment = one_row("SELECT status, outcome_reason FROM payments")
    assert payment.status == "applied"
    assert "expired" in payment.outcome_reason  # the late payment says why it was honoured
    assert scalar("SELECT processing_result FROM webhook_events") == "applied_late"


def test_late_payment_after_the_sweeper_released_the_unit_is_honoured():
    hold = holds.create_hold(1, "buyer-a")
    make_stale(hold.id)
    assert holds.release_stale_hold(1) is True  # hold 'expired', unit 'available'

    result = payments.process_event(make_event(hold.id))

    assert_sold_to_buyer_a(hold.id, result.outcome)
    assert event_types(1) == ["hold_created", "hold_expired", "payment_received", "sale_confirmed"]


def test_late_payment_before_the_sweeper_ran_is_honoured():
    # Expiry is lazy: the row still says 'active' and the unit still says 'held' by it.
    hold = holds.create_hold(1, "buyer-a")
    make_stale(hold.id)

    result = payments.process_event(make_event(hold.id))

    assert_sold_to_buyer_a(hold.id, result.outcome)
    assert event_types(1) == ["hold_created", "payment_received", "sale_confirmed"]


def test_late_payment_when_the_unit_is_held_by_another_hold_that_also_ran_out_is_honoured():
    # A's hold ran out and buyer-b took the unit over; buyer-b's hold then ran out too and
    # nobody cleaned up. Option A protects ACTIVE holds only: a hold past its expiry is not one.
    hold_a = holds.create_hold(1, "buyer-a")
    make_stale(hold_a.id)
    hold_b = holds.create_hold(1, "buyer-b")  # lazy takeover: A expired, B active
    make_stale(hold_b.id)

    result = payments.process_event(make_event(hold_a.id))

    assert_sold_to_buyer_a(hold_a.id, result.outcome)
    assert scalar("SELECT status FROM holds WHERE id = :id", id=hold_b.id) == "expired"
    assert event_types(1) == [
        "hold_created", "hold_expired", "hold_created",   # A, A's expiry, B
        "hold_expired", "payment_received", "sale_confirmed",  # B's expiry (by the payment), then A's sale
    ]
    expiry_of_b = history.get_unit_history(1)[3]
    assert (expiry_of_b.hold_id, expiry_of_b.details["detected_by"]) == (hold_b.id, "payment")


# ---------- branch 4: late payment, the unit is taken (refund_required) ----------

def test_late_payment_while_another_buyer_holds_the_unit_is_refund_required():
    hold_a = holds.create_hold(1, "buyer-a")
    make_stale(hold_a.id)
    hold_b = holds.create_hold(1, "buyer-b")  # takes over: A expired, B active and alive
    event_id = make_event(hold_a.id)

    result = payments.process_event(event_id)

    assert result.outcome == "refund_required"
    payment = one_row("SELECT status, outcome_reason FROM payments")
    assert payment.status == "refund_required"
    assert "another buyer" in payment.outcome_reason  # the reason is recorded
    # Option A: buyer-b's live hold is NOT cancelled, the unit is untouched, A's hold stays expired.
    unit = one_row("SELECT status, current_hold_id, sold_to_buyer_id FROM units WHERE id = 1")
    assert (unit.status, unit.current_hold_id, unit.sold_to_buyer_id) == ("held", hold_b.id, None)
    assert scalar("SELECT status FROM holds WHERE id = :id", id=hold_b.id) == "active"
    assert scalar("SELECT status FROM holds WHERE id = :id", id=hold_a.id) == "expired"
    row = one_row("SELECT processed_at, processing_result FROM webhook_events WHERE id = :id", id=event_id)
    assert (row.processed_at is not None, row.processing_result) == (True, "refund_required")
    assert event_types(1) == [
        "hold_created", "hold_expired", "hold_created", "payment_received", "payment_refund_required",
    ]
    refund = history.get_unit_history(1)[-1]
    assert (refund.hold_id, refund.payment_id) == (hold_a.id, scalar("SELECT id FROM payments"))
    assert "another buyer" in refund.details["reason"]


def test_late_payment_after_another_buyer_bought_the_unit_is_refund_required():
    hold_a = holds.create_hold(1, "buyer-a")
    make_stale(hold_a.id)
    hold_b = holds.create_hold(1, "buyer-b")
    payments.process_event(make_event(hold_b.id, event_id="evt-b", payment_id="pay-b"))  # B buys it

    result = payments.process_event(make_event(hold_a.id, event_id="evt-a", payment_id="pay-a"))

    assert result.outcome == "refund_required"
    unit = one_row("SELECT status, current_hold_id, sold_to_buyer_id FROM units WHERE id = 1")
    assert (unit.status, unit.current_hold_id, unit.sold_to_buyer_id) == ("sold", hold_b.id, "buyer-b")
    payments_by_id = {r.gateway_payment_id: r for r in one_all("SELECT gateway_payment_id, status, outcome_reason FROM payments")}
    assert payments_by_id["pay-b"].status == "applied"
    assert payments_by_id["pay-a"].status == "refund_required"
    assert "sold" in payments_by_id["pay-a"].outcome_reason
    assert event_types(1)[-2:] == ["payment_received", "payment_refund_required"]
    assert scalar("SELECT count(*) FROM units WHERE status = 'sold'") == 1  # sold once, never twice


def one_all(sql: str, **params):
    with engine.connect() as conn:
        return conn.execute(text(sql), params).all()


def test_a_refund_decision_is_all_or_nothing(monkeypatch):
    hold_a = holds.create_hold(1, "buyer-a")
    make_stale(hold_a.id)
    holds.create_hold(1, "buyer-b")
    event_id = make_event(hold_a.id)
    real_record_event = history.record_event

    def fail_on_refund(session, **kwargs):
        if kwargs["type"] == "payment_refund_required":
            raise RuntimeError("history write failed")
        return real_record_event(session, **kwargs)

    monkeypatch.setattr(history, "record_event", fail_on_refund)

    with pytest.raises(RuntimeError, match="history write failed"):
        payments.process_event(event_id)

    # No payment row, no payment_received, the event is still pending: a retry starts clean.
    assert scalar("SELECT count(*) FROM payments") == 0
    assert event_types(1) == ["hold_created", "hold_expired", "hold_created"]
    assert scalar("SELECT processed_at FROM webhook_events WHERE id = :id", id=event_id) is None


@pytest.mark.parametrize("round_number", range(40))
def test_a_late_payment_racing_a_new_buyer_never_sells_the_unit_twice(round_number):
    # A's hold ran out and the sweeper freed the unit. At the same instant A's payment is
    # processed and buyer-b asks for a hold. Exactly one of them may end up with the unit.
    hold_a = holds.create_hold(1, "buyer-a")
    make_stale(hold_a.id)
    assert holds.release_stale_hold(1) is True
    event_id = make_event(hold_a.id)
    barrier = threading.Barrier(2)

    # Delay one side a little (0 to ~6 ms), alternating which side by round, so the test sweeps
    # through both orders: buyer-b first and the payment first. Without it one side always wins.
    delay = (round_number // 2) * 0.0003
    pay_delay, hold_delay = (0, delay) if round_number % 2 == 0 else (delay, 0)

    def pay():
        barrier.wait()
        time.sleep(pay_delay)
        return payments.process_event(event_id).outcome

    def hold():
        barrier.wait()
        time.sleep(hold_delay)
        try:
            return holds.create_hold(1, "buyer-b").id
        except UnitUnavailable:
            return None

    with ThreadPoolExecutor(max_workers=2) as pool:
        paying, holding = pool.submit(pay), pool.submit(hold)
        outcome, hold_b_id = paying.result(), holding.result()

    unit = one_row("SELECT status, current_hold_id, sold_to_buyer_id FROM units WHERE id = 1")
    payment = one_row("SELECT status, outcome_reason FROM payments")
    if hold_b_id is None:
        # The payment got the unit first; buyer-b was refused.
        assert outcome == "applied_late"
        assert (unit.status, unit.sold_to_buyer_id) == ("sold", "buyer-a")
        assert payment.status == "applied"
    else:
        # Buyer-b got the unit first; the payment is recorded for refund, buyer-b's hold untouched.
        assert outcome == "refund_required"
        assert (unit.status, unit.current_hold_id) == ("held", hold_b_id)
        assert scalar("SELECT status FROM holds WHERE id = :id", id=hold_b_id) == "active"
        assert payment.status == "refund_required"
    assert payment.outcome_reason
    # Never both: the unit is sold or held, never sold while someone still has an active hold on it.
    assert scalar("SELECT count(*) FROM holds WHERE unit_id = 1 AND status = 'active'") == (1 if unit.status == "held" else 0)
    assert scalar("SELECT count(*) FROM units WHERE status = 'sold'") == (1 if unit.status == "sold" else 0)


# ---------- 9e: the cases that should not normally happen ----------

def test_a_second_different_payment_for_an_already_paid_hold_is_refund_required():
    # The buyer paid twice under two payment ids. The first sells the unit; the second is
    # real money that needs an outcome. (The SAME payment repeated is the duplicate no-op.)
    hold = holds.create_hold(1, "buyer-a")
    payments.process_event(make_event(hold.id, event_id="evt-1", payment_id="pay-1"))

    result = payments.process_event(make_event(hold.id, event_id="evt-2", payment_id="pay-2"))

    assert result.outcome == "refund_required"
    by_id = {r.gateway_payment_id: r for r in one_all("SELECT gateway_payment_id, status, outcome_reason FROM payments")}
    assert by_id["pay-1"].status == "applied"
    assert by_id["pay-2"].status == "refund_required"
    assert "already paid" in by_id["pay-2"].outcome_reason
    unit = one_row("SELECT status, current_hold_id, sold_to_buyer_id FROM units WHERE id = 1")
    assert (unit.status, unit.current_hold_id, unit.sold_to_buyer_id) == ("sold", hold.id, "buyer-a")
    assert event_types(1) == [
        "hold_created", "payment_received", "sale_confirmed", "payment_received", "payment_refund_required",
    ]


@pytest.mark.parametrize("round_number", range(20))
def test_two_different_payments_for_one_hold_at_the_same_moment_sell_once(round_number):
    hold = holds.create_hold(1, "buyer-a")
    first = make_event(hold.id, event_id="evt-1", payment_id="pay-1")
    second = make_event(hold.id, event_id="evt-2", payment_id="pay-2")
    barrier = threading.Barrier(2)

    def run(event_id):
        barrier.wait()
        return payments.process_event(event_id).outcome

    with ThreadPoolExecutor(max_workers=2) as pool:
        outcomes = sorted(pool.map(run, [first, second]))

    assert outcomes == ["applied", "refund_required"]
    statuses = sorted(r.status for r in one_all("SELECT status FROM payments"))
    assert statuses == ["applied", "refund_required"]  # every payment has a recorded outcome
    assert scalar("SELECT count(*) FROM units WHERE status = 'sold'") == 1
    assert scalar("SELECT status FROM holds WHERE id = :id", id=hold.id) == "paid"


def test_an_event_that_is_not_a_payment_is_ignored_and_changes_nothing_else():
    hold = holds.create_hold(1, "buyer-a")
    payments.record_webhook_event(json.dumps({"event_id": "evt-f", "event_type": "payment.failed"}).encode())
    event_id = scalar("SELECT id FROM webhook_events WHERE gateway_event_id = 'evt-f'")
    before = snapshot()

    result = payments.process_event(event_id)

    assert result.outcome == "ignored"
    assert snapshot() == before
    row = one_row("SELECT processed_at, processing_result FROM webhook_events WHERE id = :id", id=event_id)
    assert (row.processed_at is not None, row.processing_result) == (True, "ignored")
    assert scalar("SELECT status FROM holds WHERE id = :id", id=hold.id) == "active"  # the hold keeps running


def pending_state(event_id):
    row = one_row("SELECT processed_at, attempts, last_error FROM webhook_events WHERE id = :id", id=event_id)
    return (row.processed_at, row.attempts, row.last_error)


@pytest.mark.parametrize(
    "overrides",
    [
        {"amount": "100.005"},   # more decimals than the column keeps: it would be silently rounded
        {"amount": "0"},
        {"amount": "-5.00"},
        {"amount": "abc"},
        {"currency": "US"},
        {"hold_id": "not-a-uuid"},
        {"payment_id": ""},
    ],
    ids=["3-decimals", "zero", "negative", "not-a-number", "short-currency", "bad-hold-id", "empty-payment-id"],
)
def test_an_event_that_breaks_the_payload_contract_is_not_processable(overrides):
    hold = holds.create_hold(1, "buyer-a")
    hold_reference = overrides.pop("hold_id", hold.id)  # a bad hold id replaces the real one
    event_id = make_event(hold_reference, **overrides)
    before = snapshot()

    with pytest.raises(EventNotProcessable):
        payments.process_event(event_id)

    assert snapshot() == before  # nothing was applied
    assert pending_state(event_id) == (None, 0, None)  # still pending, untouched (attempts: next step)


def test_garbage_stored_by_intake_is_ignored_not_retried_forever():
    payments.record_webhook_event(b"this is not json")
    event_id = scalar("SELECT id FROM webhook_events")
    # Its type is 'unparseable', not a payment, so it is ignored rather than failing forever.
    assert payments.process_event(event_id).outcome == "ignored"


def test_a_payment_event_with_a_garbage_payload_is_not_processable():
    # Looks like a payment (type payment.succeeded) but the payload is not our contract.
    payments.record_webhook_event(json.dumps({"event_id": "evt-x", "event_type": "payment.succeeded"}).encode())
    event_id = scalar("SELECT id FROM webhook_events")

    with pytest.raises(EventNotProcessable):
        payments.process_event(event_id)

    assert pending_state(event_id) == (None, 0, None)


def test_an_event_for_an_unknown_hold_is_not_processable():
    event_id = make_event("6f1f6a50-0000-4000-8000-00000000dead")

    with pytest.raises(EventNotProcessable, match="unknown hold"):
        payments.process_event(event_id)

    assert scalar("SELECT count(*) FROM payments") == 0
    assert pending_state(event_id) == (None, 0, None)


def test_an_event_id_that_does_not_exist_is_not_processable():
    with pytest.raises(EventNotProcessable):
        payments.process_event(999_999)
