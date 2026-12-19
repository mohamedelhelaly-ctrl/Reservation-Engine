"""Launch-day load test: thousands of buyers try to hold a few hundred units at the same moment.

Run it from the repo root with the virtualenv active and the stack up (see loadtest/README.md):

    python loadtest/launch_day.py                  # 5,000 buyers, 500 units, the full scenario
    python loadtest/launch_day.py --stampede-only  # just the holds, no payments
    python loadtest/launch_day.py --buyers 300 --units 50 --wave2 100   # a small rehearsal

What it does:
  1. Resets the database to the seeded state (500 available units, nothing else).
  2. Wave 1: starts every buyer at the same instant. Each buyer picks a random unit and asks
     for a hold. On 409 (taken) the buyer tries another random unit, up to --tries attempts.
  3. Every winner is also a payer, and the "gateway" (this script) behaves like a messy real one:
        80%  pays on time
        10%  pays on time, but the webhook is delivered twice (same event at once, same event
             later, or a new event id for the same payment)
         5%  never pays (no webhook at all; the hold expires)
         5%  pays late (the webhook arrives after the hold expired)
     Webhooks that do not get a 200 are retried, like a gateway would.
  4. Wave 2: --wave2 of the buyers who lost try again while payments are still arriving, so some
     late payments find their unit free (honoured) and some find it taken (refund_required).
  5. Waits for the inbox worker to apply every stored webhook, then checks the database against
     the three rules and prints the measured numbers.

The brief does not say how buyers or the gateway behave, so this is our assumption (it goes in
the README). A timeout or a 5xx on a HOLD request ends that buyer's attempt (no blind retry: a
retry after a timeout could hold a second unit for a buyer who already got one).

Exit code 0 = no rule was violated; 1 = at least one was (the problems are printed).
Only the standard library plus httpx and psycopg, which are already project dependencies.
"""
import argparse
import asyncio
import json
import random
import resource
import statistics
import subprocess
import threading
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path

import httpx
import psycopg

DEFAULT_DB_URL = "postgresql://reservation:reservation@localhost:5433/reservation"
RESULTS_DIR = Path(__file__).resolve().parent / "results"


# ---------- small helpers ----------

def percentile(sorted_values: list[float], pct: float) -> float:
    """Nearest-rank percentile of an already sorted list (0 if empty)."""
    if not sorted_values:
        return 0.0
    rank = max(1, round(pct / 100 * len(sorted_values)))
    return sorted_values[min(rank, len(sorted_values)) - 1]


def latency_summary(seconds: list[float]) -> dict:
    ordered = sorted(seconds)
    return {
        "count": len(ordered),
        "p50_ms": round(percentile(ordered, 50) * 1000, 1),
        "p95_ms": round(percentile(ordered, 95) * 1000, 1),
        "p99_ms": round(percentile(ordered, 99) * 1000, 1),
        "max_ms": round((ordered[-1] if ordered else 0) * 1000, 1),
    }


def raise_open_file_limit(wanted: int) -> int:
    """macOS allows ~256 open sockets by default; 5,000 buyers need thousands. Raise the soft limit."""
    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    target = wanted if hard == resource.RLIM_INFINITY else min(wanted, hard)
    if soft < target:
        resource.setrlimit(resource.RLIMIT_NOFILE, (target, hard))
    return resource.getrlimit(resource.RLIMIT_NOFILE)[0]


# ---------- database: reset, sanity checks, connection sampling ----------

def reset_database(db_url: str) -> None:
    """Back to the seeded state, the same way the tests do it (units first: they point at holds)."""
    with psycopg.connect(db_url, autocommit=False) as conn:
        conn.execute("UPDATE units SET status = 'available', current_hold_id = NULL, sold_to_buyer_id = NULL")
        for table in ("unit_events", "payments", "holds", "webhook_events"):
            conn.execute(f"DELETE FROM {table}")  # table names are constants above, not input
        conn.commit()


class ResourceSampler:
    """Samples, in background threads while the test runs: DB connections and the api container's CPU/memory."""

    def __init__(self, db_url: str, container: str | None) -> None:
        self.db_url = db_url
        self.container = container
        self.db_connections: list[int] = []
        self.cpu_percent: list[float] = []
        self.memory_mb: list[float] = []
        self._stop = threading.Event()
        self._threads: list[threading.Thread] = []

    def start(self) -> None:
        self._threads.append(threading.Thread(target=self._sample_db, daemon=True))
        if self.container:
            self._threads.append(threading.Thread(target=self._sample_docker, daemon=True))
        for thread in self._threads:
            thread.start()

    def stop(self) -> None:
        self._stop.set()
        for thread in self._threads:
            thread.join(timeout=5)

    def _sample_db(self) -> None:
        try:
            with psycopg.connect(self.db_url, autocommit=True) as conn:
                while not self._stop.is_set():
                    count = conn.execute(
                        "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND pid <> pg_backend_pid()"
                    ).fetchone()[0]
                    self.db_connections.append(count)
                    self._stop.wait(0.25)
        except Exception as error:  # noqa: BLE001 - a sampling problem must not stop the test
            print(f"(db connection sampling stopped: {error})")

    def _sample_docker(self) -> None:
        while not self._stop.is_set():
            try:
                out = subprocess.run(
                    ["docker", "stats", "--no-stream", "--format", "{{.CPUPerc}}|{{.MemUsage}}", self.container],
                    capture_output=True, text=True, timeout=15,
                ).stdout.strip()
                cpu, memory = out.split("|")
                self.cpu_percent.append(float(cpu.rstrip("%")))
                used = memory.split("/")[0].strip()  # e.g. "152.3MiB"
                factor = {"KiB": 1 / 1024, "MiB": 1, "GiB": 1024}[used[-3:]]
                self.memory_mb.append(float(used[:-3]) * factor)
            except Exception:  # noqa: BLE001 - docker stats is best effort
                self._stop.wait(1)

    def summary(self) -> dict:
        return {
            "db_connections_peak": max(self.db_connections, default=None),
            "api_cpu_percent_peak": max(self.cpu_percent, default=None),
            "api_memory_mb_peak": round(max(self.memory_mb, default=0), 1) or None,
        }


# ---------- the buyers and the gateway ----------

@dataclass
class Result:
    """What happened to one request."""
    wave: int
    buyer: int
    attempt: int
    status: str  # "201", "409", "5xx", "other", "timeout", "connect_error"
    seconds: float
    since_start: float  # seconds after the common start signal when the response arrived


@dataclass
class Win:
    wave: int
    buyer: int
    unit_id: int
    hold_id: str
    expires_at: str
    since_start: float


@dataclass
class WebhookSend:
    """One POST of a payment notification to our intake endpoint."""
    status: str  # "200", "5xx", "other", "timeout", "connect_error"
    seconds: float


@dataclass
class Scenario:
    requests: list[Result] = field(default_factory=list)  # hold requests
    wins: list[Win] = field(default_factory=list)
    outcome: dict[tuple[int, int], str] = field(default_factory=dict)  # (wave, buyer) -> won / sold_out / error
    lag_ms: list[float] = field(default_factory=list)  # the generator's own scheduling delay
    webhook_sends: list[WebhookSend] = field(default_factory=list)
    behaviour: dict[str, int] = field(default_factory=dict)  # what the winners were set to do
    accepted_event_ids: set[str] = field(default_factory=set)  # intake answered 200: the gateway considers them delivered
    accepted_payment_ids: set[str] = field(default_factory=set)
    gateway_gave_up: int = 0  # notifications that never got a 200, even after retries
    payer_tasks: list[asyncio.Task] = field(default_factory=list)


def classify(response: httpx.Response) -> str:
    if response.status_code in (200, 201, 409):
        return str(response.status_code)
    return "5xx" if response.status_code >= 500 else "other"


def seconds_until(iso_time: str) -> float:
    """Seconds from now until a timestamp from the API (same machine, so the clocks agree closely)."""
    return (datetime.fromisoformat(iso_time) - datetime.now(timezone.utc)).total_seconds()


def pick_behaviour(rng: random.Random) -> str:
    """What a buyer who won a hold does about paying (the mix agreed in the plan)."""
    roll = rng.random()
    if roll < 0.80:
        return "pays_on_time"
    if roll < 0.90:
        return "pays_on_time_webhook_sent_twice"
    if roll < 0.95:
        return "never_pays"  # the webhook never arrives; the hold just expires
    return "pays_late"  # the webhook arrives after the hold expired


async def send_webhook(client: httpx.AsyncClient, base_url: str, body: dict, out: Scenario, max_tries: int = 5) -> bool:
    """Deliver one notification like a real gateway: retry with a growing pause until the intake says 200."""
    for attempt in range(1, max_tries + 1):
        began = time.perf_counter()
        try:
            response = await client.post(f"{base_url}/webhooks/payments", content=json.dumps(body))
            status = classify(response)
        except httpx.TimeoutException:
            status = "timeout"
        except httpx.TransportError:
            status = "connect_error"
        out.webhook_sends.append(WebhookSend(status, time.perf_counter() - began))
        if status == "200":
            out.accepted_event_ids.add(body["event_id"])
            out.accepted_payment_ids.add(body["payment_id"])
            return True
        await asyncio.sleep(1.0 * attempt)
    out.gateway_gave_up += 1
    return False


async def payer_task(client: httpx.AsyncClient, base_url: str, win: Win, behaviour: str, rng: random.Random, out: Scenario) -> None:
    """Everything the gateway does for ONE winning buyer after the hold was granted."""
    if behaviour == "never_pays":
        return
    remaining = seconds_until(win.expires_at)
    if behaviour == "pays_late":
        delay = max(remaining, 0.0) + rng.uniform(2.0, 6.0)  # after the hold has expired
    else:
        delay = rng.uniform(0.2, max(0.3, min(8.0, remaining - 4.0)))  # while the hold is still alive
    await asyncio.sleep(delay)

    payment_id = f"pay-{win.wave}-{win.buyer}"
    body = {
        "event_id": f"evt-{win.wave}-{win.buyer}-1", "event_type": "payment.succeeded", "payment_id": payment_id,
        "hold_id": win.hold_id, "amount": "100.00", "currency": "USD",
        "paid_at": datetime.now(timezone.utc).isoformat(),
    }
    if behaviour != "pays_on_time_webhook_sent_twice":
        await send_webhook(client, base_url, body, out)
        return
    # Duplicate delivery, in three flavours: the same event twice at the same moment, the same event
    # again a little later, or a NEW event id for the SAME payment (the gateway re-sent it as a fresh event).
    flavour = rng.choice(["same_event_at_once", "same_event_later", "new_event_same_payment_later"])
    if flavour == "same_event_at_once":
        await asyncio.gather(send_webhook(client, base_url, body, out), send_webhook(client, base_url, body, out))
        return
    await send_webhook(client, base_url, body, out)
    await asyncio.sleep(rng.uniform(1.0, 3.0))
    again = body if flavour == "same_event_later" else {**body, "event_id": f"evt-{win.wave}-{win.buyer}-2"}
    await send_webhook(client, base_url, again, out)


async def buyer_task(
    client: httpx.AsyncClient, args: argparse.Namespace, wave: int, buyer: int,
    rng: random.Random, start: asyncio.Event, t0: list[float], out: Scenario,
) -> None:
    await start.wait()  # every buyer is created first and released at the same instant
    candidates = rng.sample(range(1, args.units + 1), k=min(args.tries, args.units))  # distinct units, in the order tried
    for attempt, unit_id in enumerate(candidates, start=1):
        began = time.perf_counter()
        try:
            response = await client.post(f"{args.base_url}/units/{unit_id}/holds", json={"buyer_id": f"buyer-{buyer}"})
            status = classify(response)
        except httpx.TimeoutException:
            response, status = None, "timeout"
        except httpx.TransportError:
            response, status = None, "connect_error"
        done = time.perf_counter()
        out.requests.append(Result(wave, buyer, attempt, status, done - began, done - t0[0]))

        if status == "201":
            body = response.json()
            win = Win(wave, buyer, unit_id, body["id"], body["expires_at"], done - t0[0])
            out.wins.append(win)
            out.outcome[(wave, buyer)] = "won"
            if not args.stampede_only:
                behaviour = pick_behaviour(rng)
                out.behaviour[behaviour] = out.behaviour.get(behaviour, 0) + 1
                # The payment runs on its own, while the buyer's hold request is already finished.
                out.payer_tasks.append(asyncio.create_task(payer_task(client, args.base_url, win, behaviour, rng, out)))
            return
        if status != "409":
            out.outcome[(wave, buyer)] = "error"  # timeout, 5xx...: this buyer stops (see the module docstring)
            return
    out.outcome[(wave, buyer)] = "sold_out"  # every unit tried was taken


async def lag_monitor(out: Scenario, stop: asyncio.Event) -> None:
    """How late does the event loop wake up? A big number means the GENERATOR is the bottleneck, not the server."""
    while not stop.is_set():
        expected = time.perf_counter() + 0.05
        await asyncio.sleep(0.05)
        out.lag_ms.append(max(0.0, (time.perf_counter() - expected) * 1000))


async def release_wave(client, args, wave: int, buyers: list[int], t0: list[float], out: Scenario) -> None:
    """Create every buyer first, then release them all at once."""
    start = asyncio.Event()
    tasks = [
        asyncio.create_task(buyer_task(client, args, wave, b, random.Random(args.seed * 1_000_003 + wave * 97 + b), start, t0, out))
        for b in buyers
    ]
    await asyncio.sleep(0.5)  # let every task reach the starting line
    if wave == 1:
        t0[0] = time.perf_counter()
    start.set()  # GO
    await asyncio.gather(*tasks)


async def run_scenario(args: argparse.Namespace) -> tuple[Scenario, dict]:
    out = Scenario()
    stop_monitor = asyncio.Event()
    t0 = [0.0]
    timings: dict = {}
    limits = httpx.Limits(max_connections=None, max_keepalive_connections=None)  # no client-side queueing
    async with httpx.AsyncClient(limits=limits, timeout=httpx.Timeout(args.timeout)) as client:
        monitor = asyncio.create_task(lag_monitor(out, stop_monitor))

        # Wave 1: everybody at 10:00 sharp.
        await release_wave(client, args, 1, list(range(args.buyers)), t0, out)
        timings["wave1_seconds"] = round(time.perf_counter() - t0[0], 2)

        # Wave 2: buyers who lost try again once the last wave-1 hold has run out. Units whose buyer never paid
        # are free again, and the late payments (2-6 s after expiry) are still arriving: the two collide.
        if args.wave2 and not args.stampede_only:
            wait = max((seconds_until(w.expires_at) for w in out.wins), default=0.0)
            if wait > 0:
                await asyncio.sleep(min(wait, 40.0))
            losers = sorted(b for (wave, b), o in out.outcome.items() if wave == 1 and o == "sold_out")
            second = random.Random(args.seed).sample(losers, k=min(args.wave2, len(losers)))
            await release_wave(client, args, 2, sorted(second), t0, out)
            timings["wave2_buyers"] = len(second)
        timings["holds_phase_seconds"] = round(time.perf_counter() - t0[0], 2)

        # The gateway keeps delivering (and retrying) until every payer is done.
        if out.payer_tasks:
            await asyncio.gather(*out.payer_tasks)
        timings["until_last_webhook_seconds"] = round(time.perf_counter() - t0[0], 2)
        stop_monitor.set()
        await monitor
    return out, timings


def wait_for_inbox(db_url: str, timeout: float) -> dict:
    """After the last webhook is in, how long until the inbox worker has applied everything?"""
    began = time.perf_counter()
    with psycopg.connect(db_url, autocommit=True) as conn:
        while True:
            pending = conn.execute("SELECT count(*) FROM webhook_events WHERE processed_at IS NULL").fetchone()[0]
            if pending == 0 or time.perf_counter() - began > timeout:
                return {"seconds_to_apply_everything": round(time.perf_counter() - began, 2), "events_still_pending": pending}
            time.sleep(0.5)


# ---------- numbers ----------

def summarize(out: Scenario, timings: dict, args: argparse.Namespace) -> dict:
    duration = timings["holds_phase_seconds"]
    by_status: dict[str, list[float]] = {}
    for r in out.requests:
        by_status.setdefault(r.status, []).append(r.seconds)
    wave_outcomes = {
        f"wave{wave}": {name: sum(1 for (w, _), o in out.outcome.items() if w == wave and o == name) for name in ("won", "sold_out", "error")}
        for wave in sorted({w for w, _ in out.outcome})
    }
    wins_by_time = sorted(w.since_start for w in out.wins)
    webhook_by_status: dict[str, list[float]] = {}
    for send in out.webhook_sends:
        webhook_by_status.setdefault(send.status, []).append(send.seconds)
    return {
        "buyers": args.buyers,
        "units": args.units,
        "max_tries": args.tries,
        "timings_s": timings,
        "hold_requests_total": len(out.requests),
        "hold_requests_per_second": round(len(out.requests) / duration, 1) if duration else None,
        "status_counts": {status: len(values) for status, values in sorted(by_status.items())},
        "latency_all": latency_summary([r.seconds for r in out.requests]),
        "latency_by_status": {status: latency_summary(values) for status, values in sorted(by_status.items())},
        "buyer_outcomes": wave_outcomes,
        "holds_won": len(out.wins),
        "seconds_until_first_hold_won": round(wins_by_time[0], 2) if wins_by_time else None,
        "seconds_until_last_hold_won": round(wins_by_time[-1], 2) if wins_by_time else None,
        "winner_behaviour": dict(sorted(out.behaviour.items())),
        "webhook_sends_total": len(out.webhook_sends),
        "webhook_status_counts": {status: len(values) for status, values in sorted(webhook_by_status.items())},
        "webhook_latency": latency_summary([s.seconds for s in out.webhook_sends if s.status == "200"]),
        "webhooks_gateway_gave_up_on": out.gateway_gave_up,
        "generator_loop_lag_ms": {
            "p50": round(statistics.median(out.lag_ms), 1) if out.lag_ms else None,
            "p99": round(percentile(sorted(out.lag_ms), 99), 1),
            "max": round(max(out.lag_ms, default=0), 1),
        },
    }


def check_database(db_url: str, out: Scenario, args: argparse.Namespace) -> dict:
    """Compare what the buyers and the gateway did with what the database says. Returns the problems found."""
    with psycopg.connect(db_url, autocommit=True) as conn:
        one = lambda sql: conn.execute(sql).fetchone()[0]  # noqa: E731
        db = {
            "holds_in_db": one("SELECT count(*) FROM holds"),
            "units_held": one("SELECT count(*) FROM units WHERE status = 'held'"),
            "units_sold": one("SELECT count(*) FROM units WHERE status = 'sold'"),
            "units_that_ever_had_a_hold": one("SELECT count(DISTINCT unit_id) FROM holds"),
            "hold_created_events": one("SELECT count(*) FROM unit_events WHERE type = 'hold_created'"),
            "payments": one("SELECT count(*) FROM payments"),
            "payments_applied": one("SELECT count(*) FROM payments WHERE status = 'applied'"),
            "payments_refund_required": one("SELECT count(*) FROM payments WHERE status = 'refund_required'"),
            "sale_confirmed_events": one("SELECT count(*) FROM unit_events WHERE type = 'sale_confirmed'"),
            "webhook_events": one("SELECT count(*) FROM webhook_events"),
            "webhook_events_pending": one("SELECT count(*) FROM webhook_events WHERE processed_at IS NULL"),
            "webhook_events_with_errors": one("SELECT count(*) FROM webhook_events WHERE last_error IS NOT NULL"),
        }
        # Rule 1: a unit is never sold twice (or held by two buyers at the same time).
        violations = {
            "units_with_two_active_holds": one(
                "SELECT count(*) FROM (SELECT unit_id FROM holds WHERE status = 'active' GROUP BY unit_id HAVING count(*) > 1) x"
            ),
            # A hold may start only after the previous hold on the same unit has run out (its expires_at).
            # More holds than units is fine: holds expire during the run and the unit is taken again.
            "hold_started_before_the_previous_hold_on_the_unit_ended": one(
                """
                SELECT count(*) FROM (
                    SELECT created_at, lag(expires_at) OVER (PARTITION BY unit_id ORDER BY created_at, id) AS previous_end
                    FROM holds
                ) x WHERE previous_end IS NOT NULL AND created_at < previous_end
                """
            ),
            "units_with_two_applied_payments": one(
                "SELECT count(*) FROM (SELECT h.unit_id FROM payments p JOIN holds h ON h.id = p.hold_id "
                "WHERE p.status = 'applied' GROUP BY h.unit_id HAVING count(*) > 1) x"
            ),
            "units_with_two_sale_confirmed_events": one(
                "SELECT count(*) FROM (SELECT unit_id FROM unit_events WHERE type = 'sale_confirmed' GROUP BY unit_id HAVING count(*) > 1) x"
            ),
            "holds_created_after_the_unit_was_sold": one(
                "SELECT count(*) FROM unit_events s JOIN unit_events h ON h.unit_id = s.unit_id AND h.type = 'hold_created' "
                "AND h.id > s.id WHERE s.type = 'sale_confirmed'"
            ),
            "sold_units_not_matching_their_paid_hold_and_buyer": one(
                "SELECT count(*) FROM units u LEFT JOIN holds h ON h.id = u.current_hold_id "
                "WHERE u.status = 'sold' AND (h.id IS NULL OR h.status <> 'paid' OR h.buyer_id <> u.sold_to_buyer_id)"
            ),
            "sold_units_without_exactly_one_applied_payment": one(
                "SELECT count(*) FROM units u WHERE u.status = 'sold' AND "
                "(SELECT count(*) FROM payments p WHERE p.hold_id = u.current_hold_id AND p.status = 'applied') <> 1"
            ),
            "held_units_more_than_total": max(0, db["units_held"] + db["units_sold"] - args.units),
        }
        # Rule 2: nobody who paid loses the payment without a recorded outcome and a reason.
        violations["payments_without_outcome_or_reason"] = one(
            "SELECT count(*) FROM payments WHERE status NOT IN ('applied', 'refund_required') OR outcome_reason IS NULL"
        )
        stored_events = {row[0] for row in conn.execute("SELECT gateway_event_id FROM webhook_events")}
        stored_payments = {row[0] for row in conn.execute("SELECT gateway_payment_id FROM payments")}
        violations["delivered_notifications_missing_from_the_inbox"] = len(out.accepted_event_ids - stored_events)
        violations["delivered_payments_without_a_payment_row"] = len(out.accepted_payment_ids - stored_payments)
        violations["webhook_events_not_processed"] = db["webhook_events_pending"]
        violations["webhook_events_that_failed"] = db["webhook_events_with_errors"]
        violations["applied_payments_differ_from_units_sold"] = abs(db["payments_applied"] - db["units_sold"])

        payments_by_outcome = [
            {"status": r[0], "reason": r[1], "count": r[2]}
            for r in conn.execute(
                "SELECT status, outcome_reason, count(*) FROM payments GROUP BY status, outcome_reason ORDER BY count(*) DESC"
            )
        ]
        lag = conn.execute(
            "SELECT percentile_cont(ARRAY[0.5, 0.95, 0.99, 1.0]) WITHIN GROUP (ORDER BY extract(epoch FROM processed_at - received_at)) "
            "FROM webhook_events WHERE processed_at IS NOT NULL"
        ).fetchone()[0]

    problems = [f"{name}: {count}" for name, count in violations.items() if count]
    if db["holds_in_db"] < len(out.wins):
        problems.append(f"buyers were told about {len(out.wins)} holds but the database has only {db['holds_in_db']}")
    if db["hold_created_events"] != db["holds_in_db"]:
        problems.append("holds and hold_created history rows do not match")
    errors = sum(1 for o in out.outcome.values() if o == "error")
    notes = []
    if errors:
        notes.append(f"{errors} buyer(s) ended with an error/timeout; the database may hold a hold the buyer never saw")
    if out.gateway_gave_up:
        notes.append(f"{out.gateway_gave_up} notification(s) never got a 200 from intake; those payments are not expected in the database")
    extra = len(stored_payments - out.accepted_payment_ids)
    if extra:
        notes.append(f"{extra} payment(s) exist for notifications whose delivery the gateway saw fail (intake stored them anyway)")
    inbox_lag = {"p50_s": round(lag[0], 2), "p95_s": round(lag[1], 2), "p99_s": round(lag[2], 2), "max_s": round(lag[3], 2)} if lag and lag[0] is not None else None
    return {
        "database": db, "violations": violations, "payments_by_outcome": payments_by_outcome,
        "inbox_lag_received_to_processed": inbox_lag, "problems": problems, "notes": notes,
    }


def print_report(summary: dict, resources: dict, inbox: dict | None, check: dict) -> None:
    s = summary
    print(f"\n=== launch day: {s['buyers']} buyers, {s['units']} units, up to {s['max_tries']} tries each ===")
    print(f"timings (s): {s['timings_s']}")
    print(f"hold requests: {s['hold_requests_total']} ({s['hold_requests_per_second']}/s)   status counts: {s['status_counts']}")
    print(f"buyer outcomes: {s['buyer_outcomes']}   first hold won after {s['seconds_until_first_hold_won']} s, last after {s['seconds_until_last_hold_won']} s")
    print(f"{'request':<22}{'count':>7}{'p50 ms':>10}{'p95 ms':>10}{'p99 ms':>10}{'max ms':>10}")
    rows = {"holds: all": s["latency_all"], **{f"holds: {k}": v for k, v in s["latency_by_status"].items()}}
    if s["webhook_sends_total"]:
        rows["webhook intake (200)"] = s["webhook_latency"]
    for name, lat in rows.items():
        print(f"{name:<22}{lat['count']:>7}{lat['p50_ms']:>10}{lat['p95_ms']:>10}{lat['p99_ms']:>10}{lat['max_ms']:>10}")
    if s["webhook_sends_total"]:
        print(f"winners' behaviour: {s['winner_behaviour']}")
        print(f"webhook sends: {s['webhook_sends_total']}  status counts: {s['webhook_status_counts']}  gateway gave up on: {s['webhooks_gateway_gave_up_on']}")
        print(f"inbox: {inbox}")
        print(f"inbox lag (received to processed): {check['inbox_lag_received_to_processed']}")
        print("payments by outcome:")
        for row in check["payments_by_outcome"]:
            print(f"   {row['count']:>5}  {row['status']:<16} {row['reason']}")
    print(f"generator event-loop lag ms: {s['generator_loop_lag_ms']}  (large = the generator itself is slow)")
    print(f"resources (peaks): {resources}")
    print(f"database: {check['database']}")
    for note in check["notes"]:
        print(f"note: {note}")
    print("PROBLEMS: " + ("; ".join(check["problems"]) if check["problems"] else "none"))


# ---------- main ----------

def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--base-url", default="http://localhost:8000")
    parser.add_argument("--db-url", default=DEFAULT_DB_URL, help="direct connection used for reset, checks and sampling")
    parser.add_argument("--buyers", type=int, default=5000)
    parser.add_argument("--units", type=int, default=500)
    parser.add_argument("--tries", type=int, default=3, help="units a buyer tries before giving up")
    parser.add_argument("--wave2", type=int, default=1000, help="buyers who lost and try again once holds start expiring")
    parser.add_argument("--stampede-only", action="store_true", help="only the hold stampede: no payments, no second wave")
    parser.add_argument("--timeout", type=float, default=60.0, help="seconds before a request counts as a timeout")
    parser.add_argument("--inbox-timeout", type=float, default=180.0, help="seconds to wait for the inbox to be applied")
    parser.add_argument("--seed", type=int, default=1, help="same seed = same choices of units and behaviours")
    parser.add_argument("--container", default="reservation-engine-api-1", help="api container for CPU/memory sampling ('' to skip)")
    parser.add_argument("--no-reset", action="store_true", help="do not reset the database first")
    args = parser.parse_args()

    limit = raise_open_file_limit(args.buyers + 1000)
    if limit < args.buyers + 100:
        print(f"warning: open-file limit is only {limit}; some connections may fail inside the generator")

    health = httpx.get(f"{args.base_url}/health", timeout=5)
    health.raise_for_status()
    if not args.no_reset:
        reset_database(args.db_url)
        print("database reset: 500 units available, no other rows")

    sampler = ResourceSampler(args.db_url, args.container or None)
    sampler.start()
    out, timings = asyncio.run(run_scenario(args))
    inbox = None if args.stampede_only else wait_for_inbox(args.db_url, args.inbox_timeout)
    sampler.stop()

    summary = summarize(out, timings, args)
    resources = sampler.summary()
    check = check_database(args.db_url, out, args)
    print_report(summary, resources, inbox, check)

    RESULTS_DIR.mkdir(exist_ok=True)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    kind = "stampede" if args.stampede_only else "full"
    path = RESULTS_DIR / f"launch_day_{kind}_{stamp}.json"
    path.write_text(json.dumps({"summary": summary, "inbox": inbox, "resources": resources, "check": check}, indent=2, default=str))
    print(f"\nsaved: {path}")
    return 1 if check["problems"] else 0


if __name__ == "__main__":
    raise SystemExit(main())
