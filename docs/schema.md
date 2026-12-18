# Database Schema

PostgreSQL is the single source of truth. Five tables: three hold current state, two are logs.

| Table | Kind | Purpose |
|---|---|---|
| `units` | state | The 500 units; the row that gets locked |
| `holds` | state | One row per reservation attempt |
| `payments` | state | Business state of money, one row per gateway payment |
| `webhook_events` | log (inbox) | Raw gateway messages, stored before processing |
| `unit_events` | log (history) | Append-only history shown by `GET /units/{id}/history` |

## Design principles
- The database enforces the rules (unique constraints, partial indexes, CHECK constraints). Application checks alone are not enough under concurrency.
- Pessimistic locking: hold and confirm transactions start with `SELECT ... FOR UPDATE` on the unit row. No version column.
- Time is always the database clock, never the app clock.
- Nothing important lives only in memory; after a crash everything needed is in these tables.
- Every state change writes a `unit_events` row in the same transaction.

## SQL

```sql
-- ============ UNITS ============
CREATE TABLE units (
    id                INT PRIMARY KEY,
    status            TEXT NOT NULL DEFAULT 'available'
                      CHECK (status IN ('available', 'held', 'sold')),
    current_hold_id   UUID,          -- FK added below (circular reference)
    sold_to_buyer_id  TEXT,

    -- state must be internally consistent
    CONSTRAINT units_state_consistent CHECK (
        (status = 'available' AND current_hold_id IS NULL     AND sold_to_buyer_id IS NULL) OR
        (status = 'held'      AND current_hold_id IS NOT NULL AND sold_to_buyer_id IS NULL) OR
        (status = 'sold'      AND sold_to_buyer_id IS NOT NULL)
    )
);

-- ============ HOLDS ============
CREATE TABLE holds (
    id               UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    unit_id          INT  NOT NULL REFERENCES units(id),
    buyer_id         TEXT NOT NULL,
    status           TEXT NOT NULL DEFAULT 'active'
                     CHECK (status IN ('active', 'paid', 'expired', 'cancelled')),
    created_at       TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    expires_at       TIMESTAMPTZ NOT NULL,   -- no default: set by create_hold from HOLD_DURATION_SECONDS
    idempotency_key  TEXT          -- nullable: header is optional
);

ALTER TABLE units
    ADD CONSTRAINT units_current_hold_fk
    FOREIGN KEY (current_hold_id) REFERENCES holds(id);

-- Database-level guarantee: at most ONE active hold per unit
CREATE UNIQUE INDEX one_active_hold_per_unit
    ON holds (unit_id) WHERE status = 'active';

-- Retried requests with the same key return the same hold (NULLs don't conflict)
CREATE UNIQUE INDEX holds_idempotency
    ON holds (buyer_id, idempotency_key) WHERE idempotency_key IS NOT NULL;

-- For the expiry sweeper
CREATE INDEX holds_active_expiry
    ON holds (expires_at) WHERE status = 'active';

-- ============ PAYMENTS ============
CREATE TABLE payments (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    gateway_payment_id  TEXT NOT NULL UNIQUE,
    hold_id             UUID NOT NULL REFERENCES holds(id),
    amount              NUMERIC(14,2) NOT NULL,
    currency            CHAR(3) NOT NULL,
    status              TEXT NOT NULL DEFAULT 'received'
                        CHECK (status IN ('received', 'applied', 'refund_required', 'refunded')),
    outcome_reason      TEXT,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

-- Finds payments that still need attention
CREATE INDEX payments_unresolved
    ON payments (created_at) WHERE status IN ('received', 'refund_required');

-- ============ WEBHOOK EVENTS (inbox) ============
CREATE TABLE webhook_events (
    id                 BIGSERIAL PRIMARY KEY,
    gateway_event_id   TEXT NOT NULL UNIQUE,
    event_type         TEXT NOT NULL,
    payload            JSONB NOT NULL,           -- stored untouched
    received_at        TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    processed_at       TIMESTAMPTZ,              -- NULL = still pending
    processing_result  TEXT,
    attempts           INT NOT NULL DEFAULT 0,
    last_error         TEXT
);

-- Tiny index containing only pending events (used by recovery worker)
CREATE INDEX webhook_events_pending
    ON webhook_events (received_at) WHERE processed_at IS NULL;

-- ============ UNIT EVENTS (history, append-only) ============
CREATE TABLE unit_events (
    id          BIGSERIAL PRIMARY KEY,
    unit_id     INT  NOT NULL REFERENCES units(id),
    type        TEXT NOT NULL,   -- hold_created | hold_expired | payment_received |
                                 -- sale_confirmed | payment_refund_required | ...
    hold_id     UUID REFERENCES holds(id),
    payment_id  UUID REFERENCES payments(id),
    details     JSONB,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

CREATE INDEX unit_events_by_unit ON unit_events (unit_id, id);

-- ============ SEED ============
INSERT INTO units (id) SELECT g FROM generate_series(1, 500) AS g;
```

## Table notes

### `units`
- `status` is `available | held | sold`. `current_hold_id` points at the hold that currently holds or bought the unit.
- The CHECK makes impossible states unrepresentable (e.g. a sold unit with no buyer).
- The foreign key to `holds` is added after `holds` exists because the two tables reference each other.

### `holds`
- `id` is a UUID and doubles as the payment reference the gateway echoes back.
- `expires_at` has no default. `create_hold` sets it to `clock_timestamp() + make_interval(secs => HOLD_DURATION_SECONDS)`, so the duration is configured in one place (the app setting) and the time comes from the database clock.
- `one_active_hold_per_unit` is the last line of defence against double holds, even if application code has a bug.
- `idempotency_key` is optional. The unique index is per buyer and ignores NULLs.
- A hold whose `expires_at` has passed is expired even if `status` still says `active`; `create_hold` expires it lazily inside its own transaction.

### `payments`
- `gateway_payment_id` is unique: duplicate notifications about one payment cannot create two rows.
- `status`: `received` (seen, not decided), `applied` (unit sold to this buyer), `refund_required` (cannot give the unit; recorded, visible), `refunded` (money returned; performed outside this service).
- `outcome_reason` explains why a payment ended in its status.
- Unresolved payments are those with status `received` or `refund_required`.

### `webhook_events`
- Raw inbox. Insert with `ON CONFLICT (gateway_event_id) DO NOTHING`, commit, then return 200 to the gateway.
- `processed_at IS NULL` means pending. The recovery worker selects pending rows with `FOR UPDATE SKIP LOCKED`.
- Processing and setting `processed_at` happen in the same transaction as the state changes.
- `attempts` and `last_error` make repeatedly failing events visible instead of retrying forever.

### `unit_events`
- Insert-only. Never updated or deleted.
- `id` gives a reliable ordering (timestamps can tie).
- Written in the same transaction as the change it describes, so history cannot disagree with reality.

## Payment decision table (applied at processing time, using current state)

| Current state | Action | Payment status |
|---|---|---|
| Hold `active`, unit `held` by this hold | Hold `paid`, unit `sold` | `applied` |
| Hold already `paid` (duplicate) | No-op | unchanged |
| Hold `expired`, unit `available` | Unit `sold` to this buyer | `applied` (reason recorded) |
| Hold `expired`, unit held or sold by someone else | No change to the unit | `refund_required` (reason recorded) |