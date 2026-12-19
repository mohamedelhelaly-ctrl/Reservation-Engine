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

I tampered with the data on purpose to prove these checks can fail: a payment without a
reason, a hold overlapping another on the same unit, a missing history row and an
unprocessed webhook were all reported. (A fourth try, turning a refund into a second sale,
did nothing because that small run had no refunds, so that check is **not** shown to
fail.)

## Assumptions (the brief does not say; these are ours)

- **Buyers:** pick units at random, retry on 409, give up after 3 tries. A timeout or 5xx on a hold request ends that buyer's attempt (no blind retry: a retry after a timeout could hold a second unit).
- **Gateway:** the mix of behaviours in the table above; webhooks retried up to 5 times with growing pauses.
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
- Crash recovery under load is covered by the crash tests and a manual container kill (see `tests/test_crash_recovery.py`), not by this script.
