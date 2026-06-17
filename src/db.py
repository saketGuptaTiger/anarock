"""Database connection helpers."""

from __future__ import annotations

from contextlib import contextmanager
from typing import Generator

import psycopg2
import psycopg2.extras
from psycopg2.extensions import connection as PgConnection

from config.settings import settings

_START_HELP = """
PostgreSQL is not reachable at {host}:{port}.

Start Docker Desktop, then run:
  cd {project}
  docker compose up -d postgres redis

Wait ~10 seconds and verify:
  python scripts/check_services.py
"""


def get_connection() -> PgConnection:
    try:
        return psycopg2.connect(
            host=settings.postgres_host,
            port=settings.postgres_port,
            dbname=settings.postgres_db,
            user=settings.postgres_user,
            password=settings.postgres_password,
        )
    except psycopg2.OperationalError as exc:
        if "Connection refused" in str(exc) or "could not connect" in str(exc).lower():
            raise psycopg2.OperationalError(
                _START_HELP.format(
                    host=settings.postgres_host,
                    port=settings.postgres_port,
                    project="/Users/saket/Downloads/anarock",
                ).strip()
            ) from exc
        raise


@contextmanager
def db_cursor() -> Generator[psycopg2.extras.RealDictCursor, None, None]:
    conn = get_connection()
    try:
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            yield cur
            conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()
