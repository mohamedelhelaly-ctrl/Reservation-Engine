from logging.config import fileConfig

from alembic import context
from sqlalchemy import create_engine, pool

from app.config import settings
from app.models import Base  # importing app.models registers all 5 tables on Base.metadata

config = context.config
if config.config_file_name is not None:
    # disable_existing_loggers=False: do not silence the app's own loggers
    fileConfig(config.config_file_name, disable_existing_loggers=False)

# What `revision --autogenerate` and `alembic check` compare the database against.
target_metadata = Base.metadata


def run_migrations_online() -> None:
    # NullPool: a migration is a short-lived one-off, no need to keep connections.
    engine = create_engine(settings.database_url, poolclass=pool.NullPool)
    with engine.connect() as connection:
        context.configure(
            connection=connection,
            target_metadata=target_metadata,
            compare_type=True,
        )
        # Postgres DDL is transactional: if any step fails, the whole migration
        # rolls back and the database is left untouched.
        with context.begin_transaction():
            context.run_migrations()


# Online mode only (we always migrate a live database; no `--sql` script output).
run_migrations_online()
