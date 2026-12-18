#!/bin/sh
# Startup order (CLAUDE.md): migrations -> drain inbox -> serve HTTP -> workers.
# Step 1 only has the "serve HTTP" part; the rest is added in later steps.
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

# Step 2 adds here: alembic upgrade head

# exec replaces the shell, so uvicorn is PID 1 and receives SIGTERM directly
# (clean shutdown on `docker compose stop`).
exec uvicorn app.main:app --host 0.0.0.0 --port 8000
