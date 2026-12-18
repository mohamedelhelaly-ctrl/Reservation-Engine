from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

from app.config import settings

engine = create_engine(
    settings.database_url,
    pool_size=settings.db_pool_size,
    max_overflow=settings.db_max_overflow,
    # Test each connection with a cheap ping when borrowed, so a Postgres
    # restart does not leave us handing out dead connections.
    pool_pre_ping=True,
)

# autoflush off: writes happen only when a service says so, so the SQL emitted
# is exactly what the code shows. No commit helpers here: services own commits.
SessionLocal = sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)
