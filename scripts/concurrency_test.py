"""
Correctness tests under concurrency (assignment: "try multiple insertions at the same time").

    python scripts/concurrency_test.py [--api http://localhost:8000]

Tests
  1. 50 concurrent sends of the SAME transfer_id      -> money moves exactly once
  2. 100 concurrent distinct transfers from 1 account -> no overdraft, exact success count
  3. Same transfer_id, different amount               -> 409 Conflict
  4. 200 concurrent opposite-direction transfers      -> contention is retried, balances conserved
  5. 200 concurrent customer inserts                  -> every row stored exactly once
  6. 20 concurrent inserts with the SAME customer id  -> exactly one row created
  7. Global integrity check (/admin/integrity)        -> balance == SUM(ledger), no stuck transfers
Exit code is non-zero if any test fails.
"""
import argparse
import sys
import uuid
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal

import requests

ap = argparse.ArgumentParser()
ap.add_argument("--api", default="http://localhost:8000")
args = ap.parse_args()
API = args.api.rstrip("/")
S = requests.Session()
S.mount("http://", requests.adapters.HTTPAdapter(pool_connections=64, pool_maxsize=64))
RESULTS = []


def post(path, body, retries=5):
    """POST with client-side retry. Safe because every body carries its own id."""
    last = None
    for _ in range(retries):
        try:
            r = S.post(API + path, json=body, timeout=30)
            if r.status_code != 503:
                return r
            last = r
        except requests.RequestException as e:
            last = e
    raise RuntimeError(f"gave up: {last}")


def new_customer():
    r = post("/customers", {"name": "T", "email": f"t-{uuid.uuid4().hex}@test.io"})
    assert r.status_code == 201, r.text
    return r.json()["id"]


def new_account(balance):
    r = post("/accounts", {"customer_id": new_customer(), "initial_deposit": str(balance)})
    assert r.status_code == 201, r.text
    return r.json()["id"]


def balance(acct):
    return Decimal(S.get(f"{API}/accounts/{acct}", timeout=30).json()["balance"])


def transfer(src, dst, amount, tid=None):
    return post("/transfers", {
        "transfer_id": tid or str(uuid.uuid4()),
        "from_account_id": src, "to_account_id": dst, "amount": str(amount),
    })


def record(name, ok, detail):
    RESULTS.append((name, ok, detail))
    print(f"[{'PASS' if ok else 'FAIL'}] {name}: {detail}")


def pool_map(fn, items, workers=50):
    with ThreadPoolExecutor(max_workers=workers) as ex:
        return list(ex.map(fn, items))


def test_same_id():
    a, b = new_account(1000), new_account(0)
    tid = str(uuid.uuid4())
    rs = pool_map(lambda _: transfer(a, b, 100, tid), range(50))
    codes = Counter(r.status_code for r in rs)
    ok = codes.get(201, 0) == 1 and codes.get(201, 0) + codes.get(200, 0) == 50 and balance(a) == 900 and balance(b) == 100
    record("1 idempotent concurrent sends", ok, f"codes={dict(codes)} A={balance(a)} B={balance(b)}")


def test_no_overdraft():
    a, b = new_account(1000), new_account(0)
    rs = pool_map(lambda _: transfer(a, b, 30), range(100))
    codes = Counter(r.status_code for r in rs)
    ok = codes.get(201, 0) == 33 and codes.get(422, 0) == 67 and balance(a) == 10 and balance(b) == 990
    record("2 no overdraft under contention", ok, f"codes={dict(codes)} A={balance(a)} B={balance(b)}")


def test_conflict():
    a, b = new_account(500), new_account(0)
    tid = str(uuid.uuid4())
    r1 = transfer(a, b, 10, tid)
    r2 = transfer(a, b, 20, tid)
    ok = r1.status_code == 201 and r2.status_code == 409 and balance(a) == 490
    record("3 id reuse with different amount", ok, f"first={r1.status_code} second={r2.status_code} A={balance(a)}")


def test_opposite_directions():
    a, b = new_account(1000), new_account(1000)
    jobs = [(a, b)] * 100 + [(b, a)] * 100
    rs = pool_map(lambda j: transfer(j[0], j[1], 1), jobs)
    codes = Counter(r.status_code for r in rs)
    ok = codes.get(201, 0) == 200 and balance(a) + balance(b) == 2000 and balance(a) == 1000
    record("4 opposite-direction contention", ok, f"codes={dict(codes)} A={balance(a)} B={balance(b)}")


def test_concurrent_customer_inserts():
    ids = [str(uuid.uuid4()) for _ in range(200)]
    rs = pool_map(lambda i: post("/customers", {"id": i, "name": "C", "email": f"c-{i}@test.io"}), ids)
    codes = Counter(r.status_code for r in rs)
    stored = sum(1 for r in rs if r.status_code == 201)
    record("5 200 concurrent customer inserts", stored == 200, f"codes={dict(codes)}")


def test_same_customer_id():
    cid = str(uuid.uuid4())
    rs = pool_map(lambda _: post("/customers", {"id": cid, "name": "Dup", "email": f"dup-{cid}@test.io"}), range(20), workers=20)
    codes = Counter(r.status_code for r in rs)
    ok = codes.get(201, 0) == 1 and codes.get(201, 0) + codes.get(200, 0) == 20
    record("6 same customer id x20", ok, f"codes={dict(codes)}")


def test_integrity():
    d = S.get(API + "/admin/integrity", timeout=120).json()
    record("7 global integrity", d["ok"], str(d))


if __name__ == "__main__":
    try:
        S.get(API + "/health", timeout=10).raise_for_status()
    except Exception as e:
        sys.exit(f"API not reachable at {API}: {e}")
    for t in (test_same_id, test_no_overdraft, test_conflict, test_opposite_directions,
              test_concurrent_customer_inserts, test_same_customer_id, test_integrity):
        try:
            t()
        except Exception as e:  # noqa: BLE001
            record(t.__name__, False, f"exception: {e!r}")
    failed = [r for r in RESULTS if not r[1]]
    print(f"\n{len(RESULTS) - len(failed)}/{len(RESULTS)} passed")
    sys.exit(1 if failed else 0)
