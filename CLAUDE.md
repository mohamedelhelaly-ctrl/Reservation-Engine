# CLAUDE.md

## Project
Launch Day reservation engine (ADS Senior Engineer assessment, Task 1).
A developer sells 500 units at 10:00 sharp; ~5,000 buyers try to reserve at once.
Flow: **Hold** (10 min) -> **Confirm** (payment webhook) -> **Release** (hold expires) -> **Query** (status + full history).

This is a correctness exercise, not a feature exercise. A small system that is correct beats a large one that is not. Do NOT add features beyond the brief (no auth, no frontend, no extras).

## Rules that must never be broken
1. A unit is never sold twice.
2. A buyer who paid never loses the payment without a recorded outcome (applied or refund_required, with a reason).
3. The service can be killed and restarted at any moment and must recover to a correct state. Nothing important lives only in memory.

## Payment gateway
External and messy, like real gateways: duplicate webhooks, late webhooks, out-of-order webhooks, webhooks that never arrive, and a payment that arrives after the hold expired and someone else took the unit. Design for all of these.

## Stack
- Python, FastAPI, PostgreSQL (single source of truth)
- SQLAlchemy 2.0 style (`Mapped[...]`, `select()`, `session.execute`), Alembic migrations, Pydantic for request/response schemas
- Docker Compose: `docker compose up` must start everything with zero manual steps
- No workflow/booking engines. No Redis for locking.

## Python environment
- All local Python work happens inside a virtual environment at `.venv/` in the repo root. Never install packages globally or with `--break-system-packages`.
- Create it once: `python -m venv .venv`, then activate it (`source .venv/bin/activate`) before running anything. If it is not active, activate it first.
- Install dependencies only via `pip install -r requirements.txt -r requirements-dev.txt`. When adding a dependency, ask me first, then add it to the right requirements file (do not just `pip install` it).
- Run everything through the venv: `pytest`, `alembic`, `uvicorn`, load-test scripts.
- `.venv/` must be in `.gitignore` and never committed.
- Docker is separate: the Dockerfile installs `requirements.txt` into the image itself. The `.venv` is for local development and tests only.

## Repo structure and layering
```
app/
  main.py        app creation, routers, startup sequence
  config.py      settings (hold duration, pool size, intervals)
  database.py    engine, session factory
  models/        SQLAlchemy tables
  schemas/       Pydantic request/response models
  routers/       HTTP only
  services/      business rules + transactions (holds.py, payments.py, history.py)
  workers/       sweeper.py, inbox.py (loops that call services)
alembic/  tests/  loadtest/
```
- Layering: routers -> services -> models.
- Routers: parse input, call a service, map domain errors to status codes. No queries, no business rules.
- Services: know nothing about HTTP (raise domain errors such as UnitUnavailable). They open the transaction, take locks, apply rules, write history, and are the ONLY code that commits.
- Workers contain no business logic; they call the same service functions as the API.
- Never split one logical operation across several functions that each commit.

## Data model (see docs/schema.md, the source of truth)
`units`, `holds`, `payments`, `webhook_events` (inbox), `unit_events` (append-only history).
Do not invent columns or tables. Propose schema changes before making them.

## Concurrency and correctness conventions
- Locking strategy: pessimistic. Start hold/confirm transactions with `SELECT ... FOR UPDATE` on the unit row. No version columns, no optimistic locking.
- Database enforces invariants: partial unique index (one active hold per unit), unique `gateway_event_id`, unique `gateway_payment_id`, CHECK constraints on `units`. Application checks are not enough on their own.
- Time: always the database clock (`clock_timestamp()` / `now()`), never the app clock.
- Expiry is lazy and authoritative: a hold with `expires_at` in the past is expired. `create_hold` expires a stale hold on the unit inside its own transaction. The sweeper is cleanup only; correctness never depends on it.
- Reads (`get_unit_status`) report a unit with a past-expiry hold as available. Reads never take row locks.
- History: every state change writes a `unit_events` row in the SAME transaction. Never update or delete `unit_events`.
- Idempotency: `Idempotency-Key` header is OPTIONAL on the hold endpoint, scoped per buyer. Same key returns the original hold/outcome. Without it, no dedup.
- Webhooks, two stages:
  1. Intake: insert raw event into `webhook_events` (ON CONFLICT DO NOTHING on `gateway_event_id`), COMMIT, then return 200. Store the raw payload even if validation fails; never reject-and-lose a payment notification.
  2. Processing: one transaction that locks the event row, creates the payment row, locks the unit, decides from CURRENT state, writes changes + history, sets `processed_at`. Must be idempotent (safe to run twice).
- Payment decision table (current state at processing time):
  - hold active and holding the unit -> hold paid, unit sold, payment applied
  - hold already paid (duplicate) -> no-op
  - hold expired, unit still available -> honour it: unit sold, payment applied (reason recorded)
  - hold expired, unit held/sold by someone else -> payment refund_required (reason recorded). Option A: we do not cancel another buyer's active hold.
- "refund_required" means recorded and visible; actually moving money is outside this service (documented limitation).
- Failing events: increment `attempts`, store `last_error`, stop retrying after N attempts. Never drop them silently.
- Startup order: run migrations -> drain unprocessed `webhook_events` -> only then accept HTTP traffic -> start workers.
- Use `FOR UPDATE SKIP LOCKED` in the sweeper and inbox worker.
- Pool size is a deliberate setting; Postgres `max_connections` must exceed it.

## Assumptions (copy into README as they get confirmed)
- No authentication; buyer is identified by `buyer_id` in the request body.
- Hold duration 10 minutes, configurable.
- Webhook payload shape is not given by the brief; define a simple one (event id, event type, payment id, hold id as the payment reference, amount, currency, paid_at) and document it.

## Testing
- Tests run against a real Postgres, never SQLite (row locks, partial indexes, SKIP LOCKED).
- Required: concurrent holds on one unit (exactly one wins); duplicate webhook; late webhook (unit free vs taken); crash recovery (kill mid-processing, restart, verify no double sale and no lost payment).
- For the risky parts (concurrency, webhook processing, recovery), write the failing test first.

## How to work with me
- Work in small steps. One step per commit, one commit message that says what and why.
- Before writing code, explain the plan in plain English and wait for approval. If a step touches more than ~4 files, propose splitting it.
- Explain any non-obvious line. I must be able to defend every line in a live review.
- After writing a service function, state what happens if two requests run it at the same moment.
- Prefer explicit SQL-like statements (`update(...).where(...)`) on hot paths over ORM object mutation so the emitted SQL is clear.
- Do not rewrite or squash git history.
- Ask before adding dependencies.
- When the brief is silent, make a sensible choice and tell me so it goes in the README.

## Deliverables checklist
- [ ] Git repo with meaningful commit history
- [ ] `docker compose up` brings up everything
- [ ] README.md: how to run, API, every assumption
- [ ] OpenAPI available (FastAPI default) and referenced in README
- [ ] Load test in `loadtest/` simulating the launch minute, with run instructions and measured results
- [ ] FAILURES.md (1-2 pages, honest): how it can fail, what happens to units and payments, what I would do with more time
- [ ] AI_USAGE.md: which AI tools, used for what
- [ ] Tests

## Known limitations to record in FAILURES.md as they become real
- Single Postgres instance is a single point of failure
- Single app instance assumed; startup inbox drain does not protect against multiple instances racing
- Relies on gateway retry for the window before intake commits
- No real refund integration; refund_required is a recorded state only
- Sweeper lag (mitigated by lazy expiry)
- Gateway timestamps and clocks are not trusted for decisions