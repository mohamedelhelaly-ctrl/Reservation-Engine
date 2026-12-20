# Key Design Decisions (flow-affecting only)

## Foundation
- PostgreSQL is the single source of truth. Nothing important lives only in memory.
- The database enforces the rules (unique indexes, CHECK constraints, atomic updates), not just application code.
- Sync stack: SQLAlchemy 2.0 + psycopg, plain `def` endpoints. Pool size kept at or below the threadpool.

## Locking and time
- Pessimistic locking: every hold/confirm transaction starts with `SELECT ... FOR UPDATE` on the unit row. No version column.
- All time decisions use the database clock, never the app clock.
- Lazy expiry is authoritative: a hold whose `expires_at` has passed is expired, whatever its `status` says. `create_hold` expires a stale hold inside its own transaction.
- The sweeper is cleanup only. Correctness never depends on it.
- Status reads report a unit with an expired hold as `available`, and take no locks.
- Sweeper and inbox worker use `SKIP LOCKED`, and re-check state under a lock before acting.

## Holds
- At most one active hold per unit (partial unique index).
- `Idempotency-Key` header is optional, scoped per buyer. Same key returns the original outcome.
- Hold id doubles as the payment reference the gateway echoes back.

## Webhooks (two stages)
1. Intake: store the raw event in `webhook_events` (unique `gateway_event_id`, `ON CONFLICT DO NOTHING`), commit, then return 200. Never reject at the door; store first, judge later.
2. Processing: one transaction that locks the event, creates the payment, locks the unit, decides from CURRENT state, writes changes and history, and sets `processed_at`. Idempotent: safe to run twice.
- Recovery worker finds events with `processed_at IS NULL` and runs the same processing function as the live path.
- Failing events record `attempts` and `last_error`; they are not retried forever and never dropped silently.

## Payment decision table
| Situation | Result |
|---|---|
| Hold active and holding the unit | Hold `paid`, unit `sold`, payment `applied` |
| Hold already `paid` (duplicate) | Do nothing |
| Hold expired, unit still available | Honour it: unit `sold`, payment `applied`, reason recorded |
| Hold expired, unit held or sold by someone else | Payment `refund_required`, reason recorded |

- We never cancel another buyer's active hold to honour a late payment.
- `refund_required` is a recorded, visible state. Moving the money is outside this service.

## Startup order
1. Run migrations.
2. Drain unprocessed `webhook_events`.
3. Only then accept HTTP traffic and start workers.

## History
- Every state change writes a `unit_events` row in the same transaction. Insert-only, never updated or deleted.

## Structure
- Layering: routers → services → models. Services own transactions and are the only code that commits.
- Workers contain no business logic; they call the same services as the API.
- Tests run against a real Postgres, never SQLite.

## Assumptions
- No authentication; `buyer_id` comes in the request body.
- Hold duration is 10 minutes, configurable.
- The webhook payload shape is our own documented contract, since the brief does not define one.