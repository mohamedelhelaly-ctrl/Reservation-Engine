from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    # Values come from environment variables (or a local .env file).
    # Field name DATABASE_URL <-> env var DATABASE_URL (matching is case-insensitive).
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    database_url: str = (
        "postgresql+psycopg://reservation:reservation@localhost:5433/reservation"
    )

    # Hold lifetime. Used by create_hold in a later step; defined here so it is configurable from day one.
    hold_duration_seconds: int = 600

    # Pool size is a deliberate setting: max simultaneous DB connections is
    # db_pool_size + db_max_overflow, and must stay below Postgres max_connections.
    # overflow=0 makes the ceiling exact and predictable.
    db_pool_size: int = 20
    db_max_overflow: int = 0

    # Sweeper: background cleanup of expired holds. Correctness never depends on it
    # (create_hold and the status endpoint expire lazily), so a longer interval only means
    # the stored state lags a little behind.
    sweeper_enabled: bool = True
    sweeper_interval_seconds: float = Field(default=30.0, gt=0)
    sweeper_batch_size: int = Field(default=100, ge=1)  # units released per pass


settings = Settings()
