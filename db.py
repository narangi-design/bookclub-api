"""Postgres access. `db()` is the one way in for the app and the scripts that
share its code: a connection per block, rows as dicts, one transaction."""
import os
from contextlib import contextmanager

import psycopg2
from fastapi import HTTPException
from psycopg2.extras import RealDictCursor


def get_connection():
    """A raw connection with tuple rows — only for one-offs that manage their
    own transaction (import_survey_year.py's --dry-run rollback)."""
    return psycopg2.connect(os.getenv('DATABASE_URL'))


@contextmanager
def db(error: str | None = None):
    """`with db('Не удалось …') as cursor:` — commits when the block ends,
    rolls back on any exception. An HTTPException raised inside (a 404, a
    403) passes through as is; anything else becomes a 500 carrying `error`,
    the Russian message the bot/site shows — or propagates unchanged when no
    `error` is given (reads, scripts)."""
    conn = psycopg2.connect(os.getenv('DATABASE_URL'), cursor_factory=RealDictCursor)
    try:
        with conn.cursor() as cursor:
            yield cursor
        conn.commit()
    except HTTPException:
        conn.rollback()
        raise
    except Exception:
        conn.rollback()
        if error is None:
            raise
        raise HTTPException(status_code=500, detail=error)
    finally:
        conn.close()


def get_data(table_name: str) -> list[dict]:
    """Every row of a table — the plain public list endpoints. table_name is
    always a literal from main.py, never user input."""
    with db() as cursor:
        cursor.execute(f'SELECT * FROM {table_name}')
        return cursor.fetchall()
