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


settings = Settings()
