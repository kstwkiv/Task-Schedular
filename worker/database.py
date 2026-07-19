"""
Synchronous SQLAlchemy session for the worker.

The worker uses threads (not asyncio) because BLPOP is a blocking call and
mixing blocking I/O with asyncio requires extra care.  Using synchronous
SQLAlchemy + psycopg2 is simpler and equally performant for the worker's
access pattern.
"""

from __future__ import annotations

import logging
import os
from contextlib import contextmanager
from typing import Generator

from sqlalchemy import create_engine
from sqlalchemy.orm import Session, sessionmaker

logger = logging.getLogger(__name__)


def _build_dsn() -> str:
    user = os.getenv("POSTGRES_USER", "scheduler")
    password = os.getenv("POSTGRES_PASSWORD", "scheduler_pass")
    host = os.getenv("POSTGRES_HOST", "postgres")
    port = os.getenv("POSTGRES_PORT", "5432")
    db = os.getenv("POSTGRES_DB", "scheduler")
    # Use psycopg2 (sync) for the worker threads
    return f"postgresql+psycopg2://{user}:{password}@{host}:{port}/{db}"


DATABASE_URL = _build_dsn()

engine = create_engine(
    DATABASE_URL,
    pool_size=int(os.getenv("DB_POOL_SIZE", "10")),
    max_overflow=int(os.getenv("DB_MAX_OVERFLOW", "20")),
    pool_pre_ping=True,
    echo=os.getenv("DB_ECHO", "false").lower() == "true",
)

SessionFactory = sessionmaker(bind=engine, expire_on_commit=False)


@contextmanager
def get_db_session() -> Generator[Session, None, None]:
    """
    Context manager that provides a synchronous DB session with automatic
    commit / rollback and guaranteed cleanup.

    Usage::

        with get_db_session() as session:
            job = session.get(Job, job_id)
    """
    session: Session = SessionFactory()
    try:
        yield session
        session.commit()
    except Exception:
        session.rollback()
        raise
    finally:
        session.close()
