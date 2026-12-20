# FAILURES.md

How this system can fail, what happens to units and payments when it does, and what I would do with more time.
Everything marked *observed* was seen in a test or a run on one laptop; everything marked *by design* is
argued from the code and not independently proven.

## 1. What I am confident about, and why

- **A unit is never sold twice.** Four independent guards: the unit row lock taken first by every writer, a partial unique index (one active hold per unit), a CHECK constraint on the unit's fields, and a unique `gateway_payment_id`. Not seen once in 315 tests, in the 5,000-buyer runs, or after three `docker kill`s under load (the database was checked for overlapping holds, two sales, and sold units without exactly one applied payment).
- **Killing the process mid-processing is safe.** *Observed:* a subprocess `SIGKILL`s itself at four points in and around the processing transaction and once mid-batch; Postgres rolls back everything uncommitted, no lock is left, and the startup drain applies the event exactly once (`tests/test_crash_recovery.py`). Under load, the API was killed three times: events stored before each kill were all applied before the first healthy answer, and nothing changed afterwards in a quiet period.

## 2. Failure by failure

| What goes wrong | What happens to units | What happens to payments | Recovery |
|---|---|---|---|
| **API killed mid-hold** | Hold is committed or it is not; the unit lock dies with the connection. A buyer who retries with the same `Idempotency-Key` gets the original hold (*observed*: 5 replays under load, no second hold). Without a key a retry on the same unit gets a 409 (*observed*: the unit is held by the buyer's own first hold), so the buyer cannot tell that they hold it. | n/a | Automatic |
| **API killed mid-processing** | Rolled back as a whole; no half-sale (*observed*) | The stored webhook stays pending, then is applied once at startup | Automatic, before the port opens |
| **Killed after the webhook is stored, before the 200** | none | The gateway retries; the repeated event id is ignored | Automatic |
| **Killed before the webhook is stored** | none | **The notification is lost to us.** We rely on the gateway to retry. | Gateway retry only |
| **Postgres down** | Nothing changes. *Observed:* `/health` answers 503, everything else 500 (the intake too, so the gateway keeps retrying), the container stays up, and it works again about 2 s after Postgres returns. | Webhooks stored before the outage are safe | Automatic. **Postgres is a single point of failure: no replica, no backup.** If its disk is lost, everything is lost. |
| **Duplicate webhook** | none | Ignored by event id and by payment id (*observed* in tests and the load test) | Automatic |
| **Late webhook, unit free** | Sold anyway | `applied`, reason recorded (*observed*: 308 of 500 sales in the stressed run) | Automatic |
| **Late webhook, unit taken** | The other buyer keeps it (we never cancel a live hold) | `refund_required` with a reason. **Nothing refunds the money.** | A person, outside this service |
| **Webhook never arrives** | The hold expires and the unit is sold to someone else | **If the buyer really paid, we have no record of it.** There is no reconciliation against the gateway. | None |
| **Webhook can never be processed** (unknown hold id, broken payload) | none | Retried 5 times, then left in the inbox, pending, with `last_error` and an ERROR log. **No `payments` row exists** (the table needs a valid hold), so for this case rule 2 holds only as "visible in the inbox", not as an `applied` or `refund_required` payment. *Observed.* | A person fixes the cause, then `UPDATE webhook_events SET attempts = 0 WHERE processed_at IS NULL AND attempts >= 5;` (*observed* to restart the retries) |
| **Corrupted data** (an active hold that is not its unit's hold, a `cancelled` hold) | Untouched | The event fails and is retried, then left pending as above | A person |
| **Sweeper dead or lagging** | Stored status lags; reads and new holds already treat expired holds as expired | none | Correctness never depends on it |
| **Inbox worker dead** | Sales are confirmed late | Stay stored | The startup drain; but nothing restarts a worker that stopped while the app is up |

## 3. Where it is weak, honestly

1. **It is slow under the stampede (the most serious finding).** With 5,000 simultaneous buyers a hold request took a median of about 14 to 19 s, and webhook intake about 15 s (one laptop, untuned, generator on the same machine). I did **not** find the cause; my guess is one uvicorn process with a threadpool of about 40 over a database pool of 20, shared by holds and webhook intake. Because intake is slow, buyers who paid within their hold window had their webhook accepted after it expired: in the 20 s-hold run most of the 471 `refund_required` payments are of this kind (at least 424 of them). With the real 10-minute hold this would be far rarer, but I did not measure that.
2. **Money can be forged.** The webhook endpoint is unauthenticated and has no size limit. Anyone who knows a hold id can send a "payment" and get a unit.
3. **The history endpoint is public and shows buyer ids** and gateway payment ids. No pagination.
4. **The paid amount is never checked** (the system has no price) and `paid_at` is ignored.
5. **Retries have no backoff.** A transient error uses up its 5 attempts in about 10 s; after that a person must intervene. Nothing alerts anyone: given-up events and a failing sweeper are only logged.
6. **One instance only.** Workers are safe together (`SKIP LOCKED`, unit lock), but two instances would race on migrations and the startup drain. A long drain also delays serving, and the compose healthcheck could mark the container unhealthy meanwhile.
7. **No real refund integration**, and no endpoint to list `refund_required` payments.
8. **Small duplication:** the sweeper and inbox worker loops are near copies.

## 4. With more time

1. **Find and fix the throughput problem first:** profile; try several uvicorn workers and a larger pool; keep webhook intake out of the queue that holds use; re-run the load test with 10-minute holds and compare.
2. **Authenticate the webhook** (verify the gateway's signature) and cap the body size.
3. **Make give-ups loud:** exponential backoff, an alert on a given-up event, and an endpoint to list and retry them and the `refund_required` payments.
5. **Record unprocessable payments** (a `payments` row without a valid hold) so rule 2 holds for them too.
6. **Postgres replica and backups.** Run the crash tests in CI and extend them to kill during intake.
