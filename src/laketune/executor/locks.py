from contextlib import contextmanager

import psycopg

from laketune.config import load_settings


def is_locked(table_id):
    settings = load_settings()
    conn = psycopg.connect(settings.postgres_dsn, autocommit=True)
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT pg_try_advisory_lock(hashtext(%s)) AS acquired",
                (str(table_id),),
            )
            acquired = bool(cur.fetchone()[0])
            if acquired:
                cur.execute(
                    "SELECT pg_advisory_unlock(hashtext(%s))",
                    (str(table_id),),
                )
        return not acquired
    finally:
        conn.close()


@contextmanager
def table_lock(table_id):
    settings = load_settings()
    conn = psycopg.connect(settings.postgres_dsn, autocommit=True)
    acquired = False
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT pg_try_advisory_lock(hashtext(%s)) AS acquired",
                (str(table_id),),
            )
            acquired = bool(cur.fetchone()[0])
        try:
            yield acquired
        finally:
            if acquired and not conn.closed:
                try:
                    with conn.cursor() as cur:
                        cur.execute(
                            "SELECT pg_advisory_unlock(hashtext(%s))",
                            (str(table_id),),
                        )
                except psycopg.Error:
                    pass
    finally:
        if not conn.closed:
            conn.close()
