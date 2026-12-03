"""
Banking transfer REST API (FastAPI + CockroachDB).

Run:  uvicorn api:app --host 0.0.0.0 --port 8000

Fault-tolerance features
  1. Retry on serialization failure ... db.run_transaction (SQLSTATE 40001)
  2. Idempotent sends ................. every write has a client-generated id,
                                        claimed with INSERT ... ON CONFLICT DO NOTHING
                                        inside the same transaction as the money movement
  3. Connection failover .............. pool -> HAProxy -> any healthy node,
                                        dropped connections are retried
"""
import uuid
from contextlib import asynccontextmanager
from decimal import Decimal
from typing import Optional

from fastapi import FastAPI, HTTPException, Query, Response
from psycopg import errors
from psycopg_pool import PoolTimeout
from pydantic import BaseModel, Field, model_validator

import db

MAX_RETRIES = 10


@asynccontextmanager
async def lifespan(app: FastAPI):
    db.open_pool()
    yield
    db.close_pool()


app = FastAPI(title="Distributed Banking Transfer API", lifespan=lifespan)


# ---------------------------------------------------------------- models
class CustomerIn(BaseModel):
    id: Optional[uuid.UUID] = Field(default=None, description="Optional client-generated id (idempotency key)")
    name: str = Field(min_length=1, max_length=100)
    email: str = Field(pattern=r"^[^@\s]+@[^@\s]+\.[^@\s]+$", max_length=200)


class AccountIn(BaseModel):
    id: Optional[uuid.UUID] = Field(default=None, description="Optional client-generated id (idempotency key)")
    customer_id: uuid.UUID
    initial_deposit: Decimal = Field(default=Decimal("0"), ge=0, max_digits=16, decimal_places=2)
    currency: str = Field(default="EGP", pattern=r"^[A-Z]{3}$")


class TransferIn(BaseModel):
    transfer_id: uuid.UUID = Field(description="Client-generated id. Re-sending the same id never moves money twice.")
    from_account_id: uuid.UUID
    to_account_id: uuid.UUID
    amount: Decimal = Field(gt=0, max_digits=16, decimal_places=2)
    currency: str = Field(default="EGP", pattern=r"^[A-Z]{3}$")

    @model_validator(mode="after")
    def _different_accounts(self):
        if self.from_account_id == self.to_account_id:
            raise ValueError("from_account_id and to_account_id must differ")
        return self


# --------------------------------------------------------------- helpers
def _run(fn):
    """Run a transaction. Map 'database unreachable even after retries' to HTTP 503."""
    try:
        return db.run_transaction(fn, max_retries=MAX_RETRIES)
    except db.RETRYABLE + (PoolTimeout,):
        raise HTTPException(
            status_code=503,
            detail="database temporarily unavailable - retry with the same id",
            headers={"Retry-After": "2"},
        )


def _money(d: Decimal) -> str:
    return f"{d:.2f}"


def _customer_dict(r):
    return {"id": str(r[0]), "name": r[1], "email": r[2], "created_at": r[3].isoformat()}


def _account_dict(r):
    return {
        "id": str(r[0]),
        "customer_id": str(r[1]),
        "balance": _money(r[2]),
        "currency": r[3],
        "status": r[4],
        "created_at": r[5].isoformat(),
    }


ACCOUNT_COLS = "id, customer_id, balance, currency, status, created_at"
TRANSFER_COLS = "id, from_account_id, to_account_id, amount, currency, status, failure_reason, created_at"


def _transfer_dict(r, replayed: bool, node_id):
    return {
        "transfer_id": str(r[0]),
        "from_account_id": str(r[1]),
        "to_account_id": str(r[2]),
        "amount": _money(r[3]),
        "currency": r[4],
        "status": r[5],
        "failure_reason": r[6],
        "created_at": r[7].isoformat(),
        "replayed": replayed,
        "served_by_node": node_id,
    }


# ------------------------------------------------------------- endpoints
@app.get("/health")
def health():
    """Liveness + which CockroachDB node served this request."""
    row = _run(lambda c: c.execute("SELECT crdb_internal.node_id()").fetchone())
    return {"status": "ok", "served_by_node": row[0]}


@app.post("/customers")
def create_customer(body: CustomerIn, response: Response):
    cid = body.id or uuid.uuid4()

    def txn(conn):
        row = conn.execute(
            "INSERT INTO customers (id, name, email) VALUES (%s, %s, %s) "
            "ON CONFLICT (id) DO NOTHING RETURNING id, name, email, created_at",
            (cid, body.name, body.email),
        ).fetchone()
        created = row is not None
        if row is None:  # same id re-sent: return what is already stored
            row = conn.execute(
                "SELECT id, name, email, created_at FROM customers WHERE id = %s", (cid,)
            ).fetchone()
        return created, row

    try:
        created, row = _run(txn)
    except errors.UniqueViolation:
        raise HTTPException(409, "email already registered")
    response.status_code = 201 if created else 200
    return _customer_dict(row)


@app.post("/accounts")
def create_account(body: AccountIn, response: Response):
    aid = body.id or uuid.uuid4()

    def txn(conn):
        row = conn.execute(
            "INSERT INTO accounts (id, customer_id, balance, currency) VALUES (%s, %s, %s, %s) "
            "ON CONFLICT (id) DO NOTHING RETURNING id",
            (aid, body.customer_id, body.initial_deposit, body.currency),
        ).fetchone()
        created = row is not None
        if created and body.initial_deposit > 0:
            conn.execute(
                "INSERT INTO ledger_entries (account_id, entry_type, amount) VALUES (%s, 'opening', %s)",
                (aid, body.initial_deposit),
            )
        acct = conn.execute(f"SELECT {ACCOUNT_COLS} FROM accounts WHERE id = %s", (aid,)).fetchone()
        return created, acct

    try:
        created, acct = _run(txn)
    except errors.ForeignKeyViolation:
        raise HTTPException(404, "customer not found")
    response.status_code = 201 if created else 200
    return _account_dict(acct)


@app.get("/accounts")
def list_accounts(limit: int = Query(50, ge=1, le=1000), offset: int = Query(0, ge=0)):
    rows = _run(
        lambda c: c.execute(
            f"SELECT {ACCOUNT_COLS} FROM accounts ORDER BY id LIMIT %s OFFSET %s", (limit, offset)
        ).fetchall()
    )
    return [_account_dict(r) for r in rows]


@app.get("/accounts/{account_id}")
def get_account(account_id: uuid.UUID):
    row = _run(lambda c: c.execute(f"SELECT {ACCOUNT_COLS} FROM accounts WHERE id = %s", (account_id,)).fetchone())
    if row is None:
        raise HTTPException(404, "account not found")
    return _account_dict(row)


@app.get("/accounts/{account_id}/ledger")
def account_ledger(account_id: uuid.UUID, limit: int = Query(20, ge=1, le=500)):
    rows = _run(
        lambda c: c.execute(
            "SELECT id, transfer_id, entry_type, amount, created_at FROM ledger_entries "
            "WHERE account_id = %s ORDER BY created_at DESC LIMIT %s",
            (account_id, limit),
        ).fetchall()
    )
    return [
        {
            "id": str(r[0]),
            "transfer_id": str(r[1]) if r[1] else None,
            "entry_type": r[2],
            "amount": _money(r[3]),
            "created_at": r[4].isoformat(),
        }
        for r in rows
    ]


@app.post("/transfers")
def create_transfer(body: TransferIn, response: Response):
    """
    Move money between two accounts, exactly once.

    Everything runs in ONE serializable transaction:
      0. fast path: transfer id already stored -> return the stored result (no locks)
      1. lock both accounts, one statement each, ascending id order (SELECT ... FOR UPDATE)
      2. claim the transfer id (INSERT ... ON CONFLICT DO NOTHING)
         - conflict  -> a concurrent duplicate won the race: return its stored result
      3. validate (active, same currency, enough money)
         - invalid   -> mark transfer 'failed' and commit (so a replay gives the same answer)
      4. debit, credit, write two ledger rows, mark transfer 'completed'
    If the commit succeeds but the connection dies before the client hears about it,
    the retry finds the stored transfer in step 0 and just returns it.
    """
    amount, cur = body.amount, body.currency
    src_id, dst_id = body.from_account_id, body.to_account_id

    def stored_result(conn):
        """Return the stored row for this transfer id, or None. Rejects id reuse with other parameters."""
        row = conn.execute(f"SELECT {TRANSFER_COLS} FROM transfers WHERE id = %s", (body.transfer_id,)).fetchone()
        if row is not None and (row[1], row[2], row[3], row[4]) != (src_id, dst_id, amount, cur):
            raise HTTPException(409, "transfer_id was already used with different parameters")
        return row

    def txn(conn):
        node_id = conn.execute("SELECT crdb_internal.node_id()").fetchone()[0]

        # ---- fast path: this id was already processed (no locks taken)
        row = stored_result(conn)
        if row is not None:
            return row, True, node_id

        # ---- lock both accounts, one statement each in ascending id order.
        # (A single "ORDER BY id FOR UPDATE" is not guaranteed to lock in that order.)
        # Locking BEFORE touching `transfers` matters: the foreign keys on the
        # transfers insert would otherwise take shared locks first and two
        # concurrent transfers would deadlock when upgrading them.
        locked = {}
        for acct_id in sorted((src_id, dst_id)):
            r = conn.execute(
                "SELECT id, balance, currency, status FROM accounts WHERE id = %s FOR UPDATE",
                (acct_id,),
            ).fetchone()
            if r is not None:
                locked[acct_id] = r
        if src_id not in locked or dst_id not in locked:
            raise HTTPException(404, "account not found")
        src, dst = locked[src_id], locked[dst_id]

        # ---- claim the id. Losing a race with a concurrent duplicate lands here.
        claimed = conn.execute(
            "INSERT INTO transfers (id, from_account_id, to_account_id, amount, currency, status) "
            "VALUES (%s, %s, %s, %s, %s, 'pending') ON CONFLICT (id) DO NOTHING RETURNING id",
            (body.transfer_id, src_id, dst_id, amount, cur),
        ).fetchone()
        if claimed is None:
            return stored_result(conn), True, node_id

        reason = None
        if src[3] != "active" or dst[3] != "active":
            reason = "account_not_active"
        elif src[2] != cur or dst[2] != cur:
            reason = "currency_mismatch"
        elif src[1] < amount:
            reason = "insufficient_funds"

        if reason:
            conn.execute(
                "UPDATE transfers SET status = 'failed', failure_reason = %s WHERE id = %s",
                (reason, body.transfer_id),
            )
        else:
            conn.execute("UPDATE accounts SET balance = balance - %s WHERE id = %s", (amount, src_id))
            conn.execute("UPDATE accounts SET balance = balance + %s WHERE id = %s", (amount, dst_id))
            conn.execute(
                "INSERT INTO ledger_entries (transfer_id, account_id, entry_type, amount) VALUES "
                "(%s, %s, 'transfer_debit', %s), (%s, %s, 'transfer_credit', %s)",
                (body.transfer_id, src_id, -amount, body.transfer_id, dst_id, amount),
            )
            conn.execute("UPDATE transfers SET status = 'completed' WHERE id = %s", (body.transfer_id,))

        row = conn.execute(f"SELECT {TRANSFER_COLS} FROM transfers WHERE id = %s", (body.transfer_id,)).fetchone()
        return row, False, node_id

    try:
        row, replayed, node_id = _run(txn)
    except errors.ForeignKeyViolation:
        raise HTTPException(404, "account not found")

    # 201 = money moved now, 200 = replay of a completed transfer, 422 = business failure
    if row[5] == "failed":
        response.status_code = 422
    else:
        response.status_code = 200 if replayed else 201
    response.headers["X-Node-Id"] = str(node_id)
    return _transfer_dict(row, replayed, node_id)


@app.get("/transfers/{transfer_id}")
def get_transfer(transfer_id: uuid.UUID):
    row = _run(lambda c: c.execute(f"SELECT {TRANSFER_COLS} FROM transfers WHERE id = %s", (transfer_id,)).fetchone())
    if row is None:
        raise HTTPException(404, "transfer not found")
    return _transfer_dict(row, False, None)


# ----------------------------------------------------------------- admin
@app.get("/admin/stats")
def stats():
    """Retry counters (per API process) and connection-pool statistics."""
    return {"retries": dict(db.STATS), "pool": db.pool.get_stats()}


@app.get("/admin/integrity")
def integrity():
    """
    Consistency checks used by the tests (full table scans - for demos only).
      total_balance ........... SUM of all balances (must not change during transfers)
      mismatched_accounts ..... accounts where balance != SUM(ledger)
      bad_transfers ........... completed transfers without exactly 2 ledger rows summing to 0,
                                or non-completed transfers that have ledger rows
      pending_transfers ....... transfers stuck in 'pending' (must be 0)
      negative_balances ....... must be 0
    """

    def txn(conn):
        total = conn.execute("SELECT COALESCE(SUM(balance), 0) FROM accounts").fetchone()[0]
        mismatched = conn.execute(
            "SELECT COUNT(*) FROM accounts a "
            "LEFT JOIN (SELECT account_id, SUM(amount) AS s FROM ledger_entries GROUP BY account_id) l "
            "ON l.account_id = a.id WHERE a.balance <> COALESCE(l.s, 0)"
        ).fetchone()[0]
        bad = conn.execute(
            "SELECT COUNT(*) FROM ("
            " SELECT t.id FROM transfers t LEFT JOIN ledger_entries le ON le.transfer_id = t.id"
            " GROUP BY t.id, t.status"
            " HAVING (t.status = 'completed' AND (COUNT(le.id) <> 2 OR SUM(le.amount) <> 0))"
            "     OR (t.status <> 'completed' AND COUNT(le.id) <> 0)"
            ") x"
        ).fetchone()[0]
        pending = conn.execute("SELECT COUNT(*) FROM transfers WHERE status = 'pending'").fetchone()[0]
        negative = conn.execute("SELECT COUNT(*) FROM accounts WHERE balance < 0").fetchone()[0]
        counts = conn.execute(
            "SELECT (SELECT COUNT(*) FROM customers), (SELECT COUNT(*) FROM accounts), "
            "(SELECT COUNT(*) FROM transfers)"
        ).fetchone()
        return total, mismatched, bad, pending, negative, counts

    total, mismatched, bad, pending, negative, counts = _run(txn)
    return {
        "total_balance": _money(total),
        "mismatched_accounts": mismatched,
        "bad_transfers": bad,
        "pending_transfers": pending,
        "negative_balances": negative,
        "customers": counts[0],
        "accounts": counts[1],
        "transfers": counts[2],
        "ok": mismatched == 0 and bad == 0 and pending == 0 and negative == 0,
    }


if __name__ == "__main__":
    import uvicorn

    uvicorn.run("api:app", host="0.0.0.0", port=8000)
