# Launch-day load test

5,000 buyers try to hold 500 units at the same moment, a messy payment gateway sends the
payments, and afterwards the database is checked against the three rules:

1. a unit is never sold twice,
2. a buyer who paid never loses the payment without a recorded outcome (`applied` or `refund_required`, with a reason),
3. (crash recovery is tested separately, in `tests/test_crash_recovery.py`).

The speed numbers are real but come from one laptop (see "How to read the numbers"). The rule
checks are the main result: **no rule was violated in the full run.**

## How to run it

From the repo root, with the virtualenv active (`source .venv/bin/activate`):

```bash
# 1. Start the stack with a 20 s hold lifetime (default is 10 minutes; see "Assumptions").
docker compose -f docker-compose.yml -f loadtest/docker-compose.loadtest.yml up -d --build --force-recreate api

# 2. Run the full scenario (about 2 minutes). It resets the database first.
python loadtest/launch_day.py

# 3. Afterwards, go back to the normal 10 minute hold lifetime.
docker compose up -d --force-recreate api
```

`--force-recreate api` matters: without it Docker sometimes keeps the old container and the 20 s setting is not applied.

Other runs:

```bash
python loadtest/launch_day.py --stampede-only                       # only the holds, no payments
python loadtest/launch_day.py --buyers 300 --units 50 --wave2 100   # a small rehearsal (about 30 s)
python loadtest/launch_day.py --help                                # every option

# The crash test: SIGKILL the api container three times during the run (see "Crash under load")
python loadtest/launch_day.py --kill-at 20,55,95 --webhook-tries 8 --retries 6
```

Exit code **0** means no rule was violated, **1** means at least one was (the problems are
printed). Every run writes its numbers to `loadtest/results/launch_day_<kind>_<time>.json`.
The script needs nothing new: only `httpx` and `psycopg`, already in the requirements. It
talks to the API on `localhost:8000` and to Postgres directly on `localhost:5433` (reset,
checks and connection sampling).

## The scenario

| Step | What happens |
|---|---|
| Reset | 500 units available, every other table empty. |
| Wave 1 | 5,000 buyers are released at the same instant. Each asks for a hold on a random unit; on 409 it tries another random unit, up to 3 tries, then gives up. |
| Payments | Every winner is set to one of four behaviours (below). Webhooks that do not get a 200 are retried, like a real gateway would. |
| Wave 2 | After the last wave-1 hold has run out, 1,000 of the buyers who lost try again, while late payments are still arriving. |
| Wait and check | The script waits until the inbox worker has applied every stored webhook, then checks the database. |

| Winner behaviour | Share | What it tests |
|---|---|---|
| Pays on time | 80% | the normal path |
| Pays on time, webhook delivered twice | 10% | duplicates: the same event at once, the same event later, or a new event id for the same payment |
| Never pays | 5% | the webhook never arrives, the hold just expires |
| Pays late | 5% | the webhook arrives after the hold expired |

### What is checked afterwards (all from the database)

- No unit held by two buyers at the same time (a hold never starts before the previous hold on that unit has run out), and no unit with two active holds.
- No unit sold twice: at most one applied payment and one `sale_confirmed` event per unit, no hold created after a sale, and sold units equal applied payments.
- Every sold unit points at a paid hold of the same buyer, with exactly one applied payment.
- Every payment is `applied` or `refund_required`, and has a reason.
- Every notification the gateway saw accepted (HTTP 200) is in the inbox, and every accepted payment has a payment row.
- Nothing is left pending in the inbox and no event failed.
- Holds match `hold_created` history rows.
- With `--retries`: no retried request created a second hold for the same buyer and unit.
- After the run, with no traffic for 5 s (`--quiet-seconds`), nothing that records money or sales changes: payments, webhook events, payment and sale history, sold units and paid holds. (Holds and units that merely expire are left out: the sweeper may still tidy those, which is not re-applying a payment.)

I tampered with the data on purpose to prove these checks can fail: a payment without a
reason, a hold overlapping another on the same unit, a missing history row and an
unprocessed webhook were all reported. (A fourth try, turning a refund into a second sale,
did nothing because that small run had no refunds, so that check is **not** shown to
fail.) The quiet-period check was shown to fail the same way: a changed payment, an event
marked unprocessed and an added sale row were each detected.

## Assumptions (the brief does not say; these are ours)

- **Buyers:** pick units at random, retry on 409, give up after 3 tries. A timeout or 5xx on a hold request ends that buyer's attempt (no blind retry: a retry after a timeout could hold a second unit).
- **Buyers in the crash test (`--retries N`):** every hold request carries an `Idempotency-Key` (one per buyer and unit), and after a failure the buyer cannot interpret (refused or cut connection, timeout, 5xx) it asks again, up to N times. This is safe because the same key returns the original hold. Without it a single kill would end thousands of buyers at once (my first attempt did exactly that and was discarded).
- **Gateway:** the mix of behaviours in the table above; webhooks retried with growing pauses, 5 times by default and 8 in the crash test (`--webhook-tries`), about 28 s in total.
- **Hold lifetime 20 s for the test** (`loadtest/docker-compose.loadtest.yml`), so expiry and late payments happen within one run. This is the only difference from the normal stack.
- **Where it runs:** generator, Docker and Postgres on the same laptop.

## Measured results

Full scenario, 5,000 buyers, 500 units, one run (`results/launch_day_full_20261219T224815Z.json`).
Stack as shipped: one uvicorn process, database pool of 20, Postgres `max_connections=200`, nothing tuned.

| | |
|---|---|
| Wave 1 (5,000 buyers) finished after | 67 s |
| Holds phase including wave 2 | 114 s |
| Hold requests | 16,647 (about 147 per second) |
| Hold statuses | 1,018 × 201, 15,622 × 409, 7 connection errors, **0 × 5xx** |
| First hold granted | after 4.1 s |
| Webhooks sent | 1,069, every one answered 200 at the first try (no retries needed, none given up) |
| Final state | **500 units sold**, 971 payments: 500 applied, 471 `refund_required`, all with a reason |
| Inbox | 1,002 events stored, 0 pending, 0 failed, everything applied 1.5 s after the last webhook |
| Peak DB connections / API CPU / API memory | 21 / 189% of one core / 203 MB |
| Rule check | **no problems** (exit code 0) |

| Request | count | p50 | p95 | p99 | max |
|---|---:|---:|---:|---:|---:|
| Hold, all | 16,647 | 18.7 s | 25.3 s | 45.9 s | 60.6 s |
| Hold, 201 (won) | 1,018 | 16.4 s | 27.9 s | 47.4 s | 56.2 s |
| Hold, 409 (taken) | 15,622 | 18.7 s | 25.3 s | 45.7 s | 60.6 s |
| Webhook intake, 200 | 1,069 | 15.8 s | 33.6 s | 46.2 s | 54.6 s |

| Inbox lag (webhook stored → applied, from database timestamps) | p50 | p95 | p99 | max |
|---|---:|---:|---:|---:|
| | 1.0 s | 2.4 s | 3.0 s | 3.0 s |

| Payments by outcome | count |
|---|---:|
| applied: paid while the hold was active | 192 |
| applied: paid after the hold expired, unit still free (honoured) | 308 |
| refund_required: paid after expiry, unit held by another buyer | 426 |
| refund_required: paid after expiry, unit sold to another buyer | 45 |

Behaviour mix actually drawn for the 1,018 winners: 826 pay on time, 98 pay on time with a
duplicate webhook, 47 never pay, 47 pay late.

Stampede only (no payments), same 5,000 buyers (`results/launch_day_stampede_20261219T224212Z.json`):
13,453 hold requests in 56 s (240 per second), p50 16.6 s, p99 32.3 s, 12 connection errors,
no 5xx, no rule violated. Earlier runs of the same scenario gave 230 to 240 requests per second
(two runs only, so I cannot say how much the figure varies).

## Crash under load: killing the API container

`--kill-at 20,55,95` sends `SIGKILL` to the API container (`docker kill`: no shutdown code
runs, like a crashed process) at those seconds after wave 1 starts, while 5,000 buyers and the
gateway keep going. Each time the script first waits (up to 10 s) until at least one webhook is
stored but not yet applied, so the kill lands with work in the inbox. Then it brings the
container back and records what it saw. The database is never stopped.

Docker's restart policy did **not** bring the container back after `docker kill` (the script
waits 3 s, then runs `docker start` on the same container, so the 20 s hold setting stays).

### What happened (`results/launch_day_full_with_kills_20261219T231400Z.json`, one run)

| | Kill 1 | Kill 2 | Kill 3 |
|---|---:|---:|---:|
| Planned / actual second | 20 / 27.6 | 55 / 56.1 | 95 / 95.1 |
| Down for | 5.1 s | 5.2 s | 4.8 s |
| Events stored but not applied at the kill | 14 | 1 | 3 |
| Events applied by the startup drain (container log) | 7 | 1 | 3 |
| Events stored **before the kill** still pending at the first healthy answer | **0** | **0** | **0** |
| Hold requests / webhook sends that failed while down | 3,932 / 440 | 3,330 / 354 | 0 / 9 |
| Open DB sessions at the kill / at the first healthy answer | 21 / 3 | 21 / 3 | 21 / 3 |

Kill 1 came late because the first webhooks only reach the intake after about 16 s under this load.
For kills 2 and 3 the events pending at the kill equal the events the startup drain applied. For
kill 1 the drain applied 7 of the 14: I believe the old worker applied the other 7 in the few
milliseconds between my look at the database and the kill, but I did not verify that.

| Final state, after the third restart | |
|---|---|
| Buyers | 5,000 + 1,000 in wave 2; **0 buyers ended in error** (7,441 cut-off and 405 refused hold requests were all retried) |
| Retried requests answered as a replay (HTTP 200) | 5: the first request had committed and only the answer was lost; none created a second hold |
| Holds | 1,408 granted, 1,408 `hold_created` rows |
| Units | **499 sold**, 0 held, 1 left available (I did not look into why that one was not sold) |
| Payments | 1,344: 499 applied, 845 `refund_required`, every one with a reason |
| Inbox | 1,383 events, 0 pending, 0 failed; 0 notifications the gateway gave up on |
| Quiet period (5 s, no traffic) | payments, events, sales and paid holds unchanged |
| Rule check | **no problems** (exit code 0); all 15 violation counters are 0 |

So after three crashes mid-launch: no unit was sold or held twice, and every notification the
gateway saw accepted is in the inbox with a payment row and an outcome. Nothing was applied twice.

### What this does not show

- **A kill in the middle of one event's transaction.** At each kill 1 to 14 events were waiting,
  but I cannot tell whether one was halfway through its transaction at that moment. That exact case is
  covered by the deterministic crash tests (`tests/test_crash_recovery.py`), which kill at five
  chosen points inside `process_event`. This run covers the realistic mix; those tests cover the worst moment.
- **The orphaned-session case.** If the dead process's database session is still blocked on a lock
  when the app restarts, the startup drain skips that event (it uses `SKIP LOCKED`) and the inbox
  worker applies it about 2 s later. That did not happen here: nothing stored before a kill was
  pending at the first healthy answer, and the open-session count dropped from 21 to 3, so the dead
  process's sessions were gone by then. It is a single observation at three moments, not a proof it
  cannot happen.
- **How often.** Three kills in one run on one laptop show that the failure cases did not occur, not
  how likely they are.
- **Why 845 payments were refunded.** Mostly the same overload effect as in the main run, plus the
  outages: webhooks were accepted only after their 20 s hold had expired and another buyer held the
  unit. Each is recorded as `refund_required` with a reason. I did not measure how many were caused
  by the kills themselves.
- The slowness found in the main run is unchanged (median hold request about 14 s).

## How to read the numbers

- **The rules held; the speed did not.** Nothing was sold twice and no payment was lost
  under 5,000 simultaneous buyers, duplicate webhooks and late payments. But a buyer waited
  a median of about 17 s for an answer, and the first hold came after 4 s. That is not an
  acceptable launch-day experience, and it is the main weakness this test found.
- **Where the time goes is not proven.** My hypothesis, not a measurement: one uvicorn
  process runs the sync routes in a threadpool of about 40 threads over a database pool of
  20, and hold requests and webhook intake share both, so 5,000 requests queue behind each
  other. API CPU peaked at 189% of one core, so it is busy but not obviously the limit.
  Finding the real cause needs profiling and is not done.
- **The generator is part of the latency.** Its own event-loop lag had a p99 of 4.3 s (max
  6.0 s), so some of the measured latency is the generator, not the server. I did not measure
  how much.
- **The 471 refunds are mostly the overload, not the gateway.** Only 47 winners were meant
  to pay late, so at least 424 refunds are winners who paid "on time" but whose webhook took
  about 16 s to be accepted, after their 20 s hold had expired, by which time someone else
  held the unit. The rule held (each is recorded as `refund_required` with a reason and the
  other buyer's hold was never cancelled), but this shows a slow intake turns directly into
  refunds. With the real 10 minute hold it would be far rarer. I did not rerun with a
  longer hold to measure that.
- **308 of the 500 sales were late payments honoured** because the unit was still free. This
  is the "hold expired, unit still available" rule doing its job.
- **More holds than units is correct.** 1,018 holds were granted for 500 units because holds
  expired during the run and the units were taken again, one buyer after another.
- **The 7 connection errors** happened at the very start, when thousands of connections
  open at once. I did not verify the cause (a full listen queue is my guess).
- **Inbox lag is small:** webhooks are applied about a second after they are stored, even
  while the API is saturated. The worker does not go through HTTP; I did not test why it
  stays fast, only that it did.
- **Single runs.** Each figure is one run on one laptop. Do not quote them as capacity.

## Limits of this test

- Same machine for generator, Docker and database; Docker Desktop adds its own overhead.
- No tuning attempted, so these are baseline numbers, not the best this design can do.
- One run per scenario, so run-to-run variation is unknown.
- The gateway is simulated by the same process that creates the load.
- Only `payment.succeeded` events are sent (no failures, no out-of-order events).
- Only the API container is killed. The database is never stopped (a single Postgres is a known single point of failure), and the whole machine is never killed.
- The crash test kills exactly three times, at chosen moments, once the inbox has work; it does not search for the worst moment (that is what `tests/test_crash_recovery.py` does).
