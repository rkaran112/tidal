"""Thin psycopg helpers. The sink deliberately uses raw SQL, not an ORM, because
the exactly-once story is about one explicit multi-statement transaction and it
should read exactly like the SQL in SPEC.md section 2.
"""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager

import psycopg

from tidal.config import get_settings


def connect(*, autocommit: bool = False) -> psycopg.Connection:
    """Open a new connection to the sink. Callers own the transaction boundary."""
    settings = get_settings()
    return psycopg.connect(settings.database_url, autocommit=autocommit)


@contextmanager
def connection(*, autocommit: bool = False) -> Iterator[psycopg.Connection]:
    conn = connect(autocommit=autocommit)
    try:
        yield conn
    finally:
        conn.close()
