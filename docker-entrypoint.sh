#!/bin/sh
# Startup order (CLAUDE.md): migrations -> drain inbox -> serve HTTP -> workers.
# This script does the first step (migrations), then starts uvicorn. The drain and the
# workers are in the app's startup (app/main.py lifespan): uvicorn opens the port only
# after the drain has finished, so no request is served before the inbox is applied.
set -e

# Belt and braces: Compose already waits for the db healthcheck, but this also
# covers `docker run` and restarts where Postgres is briefly down.
python - <<'PY'
import sys, time
from sqlalchemy import create_engine, text
from app.config import settings

engine = create_engine(settings.database_url)
for attempt in range(30):
    try:
        with engine.connect() as conn:
            conn.execute(text("SELECT 1"))
        sys.exit(0)
    except Exception as exc:
        print(f"waiting for database ({attempt + 1}/30): {exc.__class__.__name__}", flush=True)
        time.sleep(1)
print("database never became reachable", file=sys.stderr)
sys.exit(1)
PY

# Migrations run BEFORE the app accepts traffic. `upgrade head` is idempotent: when the
# database is already current it does nothing, so restarts are safe. With `set -e`, a failed
# migration stops the container here instead of serving against a wrong schema.
alembic upgrade head

# exec replaces the shell, so uvicorn is PID 1 and receives SIGTERM directly
# (clean shutdown on `docker compose stop`).
exec uvicorn app.main:app --host 0.0.0.0 --port 8000
