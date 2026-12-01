import os
import json
from contextlib import contextmanager

from psycopg2 import pool as pg_pool
from psycopg2.extras import RealDictCursor

_pool = pg_pool.SimpleConnectionPool(
    1, 10,
    host=os.environ.get("POSTGRES_HOST", "postgres"),
    port=int(os.environ.get("POSTGRES_PORT", "5432")),
    user=os.environ.get("POSTGRES_USER", "redislrn"),
    password=os.environ.get("POSTGRES_PASSWORD", "redislrn"),
    dbname=os.environ.get("POSTGRES_DB", "redislrn"),
)


@contextmanager
def get_conn():
    conn = _pool.getconn()
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        _pool.putconn(conn)


def query(sql, params=None, fetch=False):
    with get_conn() as conn:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(sql, params or ())
            if fetch:
                return cur.fetchall()
            return None


def query_one(sql, params=None):
    rows = query(sql, params, fetch=True)
    return rows[0] if rows else None


def log_event(session_id, event_type, origin, userid=None, detail=None):
    query(
        """INSERT INTO session_events (session_id, userid, event_type, origin, detail)
           VALUES (%s, %s, %s, %s, %s)""",
        (session_id, userid, event_type, origin, json.dumps(detail or {})),
    )
