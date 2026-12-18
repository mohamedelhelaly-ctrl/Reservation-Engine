from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError

from app.database import SessionLocal


def database_is_reachable() -> bool:
    """True if Postgres answers a trivial query. Read-only: nothing to commit."""
    try:
        with SessionLocal() as session:
            session.execute(text("SELECT 1"))
        return True
    except SQLAlchemyError:
        return False
