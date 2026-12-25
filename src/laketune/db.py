from contextlib import contextmanager

import psycopg
from psycopg.rows import dict_row

from laketune.config import load_settings


@contextmanager
def get_connection():
    settings = load_settings()
    conn = psycopg.connect(settings.postgres_dsn, row_factory=dict_row, autocommit=True)
    try:
        yield conn
    finally:
        conn.close()


def fetch_one(sql, params=None):
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(sql, params or {})
            return cur.fetchone()


def fetch_all(sql, params=None):
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(sql, params or {})
            return cur.fetchall()


def execute(sql, params=None):
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(sql, params or {})


def try_advisory_lock(table_id):
    row = fetch_one(
        "SELECT pg_try_advisory_lock(hashtext(%(table_id)s)) AS acquired",
        {"table_id": str(table_id)},
    )
    return bool(row["acquired"])


def advisory_unlock(table_id):
    row = fetch_one(
        "SELECT pg_advisory_unlock(hashtext(%(table_id)s)) AS released",
        {"table_id": str(table_id)},
    )
    return bool(row["released"])
