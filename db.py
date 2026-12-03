"""
Database access helpers for the banking transfer project.

Provided by the template:
  - a connection pool that points at HAProxy (so node failures are survivable)
  - run_transaction(): retries on serialization conflicts and dropped connections

Added by us:
  - default database is `bank`
  - retry statistics (exposed by the API at /admin/stats)
  - SQLSTATE 40003 (statement completion unknown) treated as retryable

Idempotency is NOT handled here. It lives in api.py: every write carries a
client-generated id and is inserted with ON CONFLICT (id) DO NOTHING, so a
retry after an ambiguous failure can never apply the same operation twice.
"""
import os
import random
import threading
import time

import psycopg
from psycopg import errors
from psycopg_pool import ConnectionPool

DSN = os.getenv(
    "DATABASE_URL",
    "postgresql://root@localhost:26258/bank?sslmode=disable",
)

# Short max_lifetime and a health check make the pool drop connections to a
# node that has died instead of handing them to your code.
pool = ConnectionPool(
    DSN,
    min_size=int(os.getenv("POOL_MIN", "2")),
    max_size=int(os.getenv("POOL_MAX", "20")),
    max_lifetime=60,
    check=ConnectionPool.check_connection,
    open=False,
)


def open_pool():
    pool.open(wait=True, timeout=30)


def close_pool():
    pool.close()


# SQLSTATE 40001: serialization failure (CockroachDB asks you to retry).
# SQLSTATE 40003: statement completion unknown (ambiguous result).
# Connection-level errors happen when a node dies mid-request.
_RETRYABLE = [
    errors.SerializationFailure,
    psycopg.OperationalError,
    psycopg.InterfaceError,
]
if hasattr(errors, "StatementCompletionUnknown"):
    _RETRYABLE.append(errors.StatementCompletionUnknown)
RETRYABLE = tuple(_RETRYABLE)

# Counters so the load test / report can show how often retries happen.
STATS = {"transactions": 0, "retries": 0, "serialization_retries": 0, "connection_retries": 0}
_stats_lock = threading.Lock()


def _bump(**kw):
    with _stats_lock:
        for k, v in kw.items():
            STATS[k] += v


def run_transaction(fn, max_retries=8, base_delay=0.05, max_delay=2.0):
    """
    Run fn(conn) inside a transaction, retrying on retryable errors.

    fn must be safe to run more than once: it gets a fresh transaction each
    attempt, and nothing from a failed attempt is kept.

    Example:
        def send(conn):
            conn.execute("INSERT INTO ... VALUES (%s, %s)", (a, b))
        run_transaction(send)
    """
    attempt = 0
    _bump(transactions=1)
    while True:
        try:
            with pool.connection() as conn:
                with conn.transaction():
                    return fn(conn)
        except RETRYABLE as e:
            attempt += 1
            kind = "serialization_retries" if isinstance(e, errors.SerializationFailure) else "connection_retries"
            _bump(retries=1, **{kind: 1})
            if attempt > max_retries:
                raise
            # Exponential backoff with full jitter
            delay = min(max_delay, base_delay * (2 ** attempt))
            time.sleep(random.uniform(0, delay))
            print(f"[retry {attempt}/{max_retries}] {type(e).__name__}: {e}")
        # Any other exception (constraint violation, bad SQL) is a real bug:
        # let it propagate.


if __name__ == "__main__":
    open_pool()
    print(run_transaction(lambda c: c.execute("SELECT version()").fetchone()))
    close_pool()
