from sqlalchemy.orm import DeclarativeBase


class Base(DeclarativeBase):
    """Common parent of all tables. Base.metadata is what Alembic compares the database to."""
