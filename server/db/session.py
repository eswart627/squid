from collections.abc import Generator

from sqlalchemy import create_engine
from sqlalchemy.orm import DeclarativeBase, Session, sessionmaker

from server.core.config import settings

# Reusable connection pool to PostgreSQL (created once when the app starts).
engine = create_engine(settings.database_url)

# Factory that produces a new database session for each request.
SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)


class Base(DeclarativeBase):
    """Parent class for all SQLAlchemy ORM table models."""


def get_db() -> Generator[Session, None, None]:
    """Yield one database session per request and always close it afterward."""
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()
