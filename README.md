# Distributed Banking Transfer System (CockroachDB)

Final project - Distributed Database Systems, Fall 2026 (Dr. Hatem).
A simple banking transfer service on a **3-node CockroachDB v23.1 cluster** behind **HAProxy**,
with a **FastAPI** REST layer that survives serialization conflicts, duplicate sends and node failures.

```
 client / Locust ──► FastAPI (api.py) ──► psycopg pool ──► HAProxy :26257 ──► roach1 ┐
                                                          (health checks)   roach2 ├─ Raft, 3 replicas per range
                                                                            roach3 ┘
```

## Requirement checklist

| Assignment requirement | Where |
|---|---|
| Schema suited for a distributed DB | `schema.sql` (UUID PKs, append-only ledger, no hot rows except the accounts themselves) |
| ERD | `docs/erd.png`, `docs/erd.svg`, `docs/ERD.md` |
| 2-4 node cluster | `docker-compose.yml` (3 nodes + HAProxy) |
| Retry on serialization failure | `db.run_transaction` (SQLSTATE 40001, exponential backoff + jitter) |
| Idempotent sends | `transfers.id` is a client-generated key, claimed with `ON CONFLICT DO NOTHING` in the same transaction as the money movement (`api.py`) |
| Connection failover | psycopg pool (`check`, `max_lifetime`) + HAProxy health checks + retry on dropped connections |
| Load test, all nodes utilised | `loadtest/locustfile.py`, per-request `served_by_node`, HAProxy stats, Admin UI |
| Stress: take down a node | `scripts/failover_demo.py` |
| Stress: concurrent insertions | `scripts/concurrency_test.py` |
| PDF report | `report/Dist_DB_Report.pdf` |

## 1. Start the cluster

```bash
docker compose up -d          # 3 CockroachDB nodes + init + HAProxy
docker compose ps             # all up
```
HAProxy stats: <http://localhost:8404> - Admin UI: <http://localhost:8080> (also 8081, 8082).

## 2. Install and create the schema

```bash
python -m venv .venv && source .venv/bin/activate      # Windows: .venv\Scripts\activate
pip install -r requirements.txt
python scripts/init_db.py            # schema.sql + seed.sql  (use --reset to wipe the bank database)
```
Seed result: 102 customers, 202 accounts (+ one opening ledger row each).

## 3. Run the API

```bash
uvicorn api:app --host 0.0.0.0 --port 8000                # dev
uvicorn api:app --host 0.0.0.0 --port 8000 --workers 4    # load testing (4 processes x pool of 20)
```
Interactive docs: <http://localhost:8000/docs>

| Method | Path | Purpose |
|---|---|---|
| GET | `/health` | liveness + `served_by_node` |
| POST | `/customers` | create customer (optional client `id` = idempotency key) |
| POST | `/accounts` | create account with `initial_deposit` |
| GET | `/accounts`, `/accounts/{id}`, `/accounts/{id}/ledger` | read balances / history |
| POST | `/transfers` | **idempotent** transfer, body contains `transfer_id` |
| GET | `/transfers/{id}` | look a transfer up |
| GET | `/admin/integrity` | invariants: balance == SUM(ledger), no stuck transfers (demo only, full scans) |
| GET | `/admin/stats` | retry counters + pool stats (per API process) |

Transfer example (Alice -> Bob, from the seed data):
```bash
TID=$(python -c "import uuid;print(uuid.uuid4())")
curl -s -X POST localhost:8000/transfers -H 'content-type: application/json' -d '{
  "transfer_id": "'$TID'",
  "from_account_id": "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa",
  "to_account_id":   "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb",
  "amount": "100.50"}'
# send the exact same command again -> HTTP 200, "replayed": true, balances unchanged
```
Status codes: `201` money moved now - `200` replay of an already completed transfer - `422` business failure
(`insufficient_funds`, `account_not_active`, `currency_mismatch`; replays return the same answer) -
`409` id reused with different parameters - `404` unknown account - `503` database unreachable after all retries
(retry with the same id).

## 4. Tests

```bash
python scripts/concurrency_test.py          # 7 correctness tests under concurrency, must print 7/7 passed
locust -f loadtest/locustfile.py --host http://localhost:8000                      # web UI on :8089
locust -f loadtest/locustfile.py --host http://localhost:8000 --headless -u 100 -r 20 -t 60s --csv results/load
HOT_ACCOUNTS=5 locust ...                   # contention mode: forces serialization retries (see /admin/stats)
python scripts/failover_demo.py             # stops roach2 at 15 s, restarts at 40 s, prints a per-second timeline
```
While Locust runs, show: HAProxy stats (sessions per node), Admin UI -> *Metrics -> SQL Statements* and
*Replication -> Replicas per node*, and `served_by_node` spread in the failover timeline.
Note: CockroachDB node ids (1, 2, 3) follow join order, not the `roachN` names - the Admin UI shows the mapping.

### Failover demo by hand
```bash
python scripts/failover_demo.py --manual     # then in another terminal:  docker compose stop roach2
docker compose start roach2                  # bring it back
```
With one node down, 2 of 3 replicas of every range remain, so Raft keeps quorum and the cluster stays available.
Stopping **two** nodes loses quorum and the cluster correctly refuses to serve - worth showing in the report.

## Repo layout
```
api.py  db.py  schema.sql  seed.sql  requirements.txt
docker-compose.yml  haproxy/haproxy.cfg           (provided template, unchanged)
scripts/   init_db.py  concurrency_test.py  failover_demo.py
loadtest/  locustfile.py
docs/      erd.png  erd.svg  erd.dot  ERD.md
report/    Dist_DB_Report.pdf
```

## Design notes (short)
* **UUID keys** spread writes over the key space; sequential ids would funnel every insert into one range/node.
* **Exactly-once transfers**: id claim + balance updates + ledger rows commit atomically. If the commit succeeds but the
  connection drops before the client hears back, the retry finds the stored transfer and returns it.
* **Lock order**: both accounts are locked with `SELECT ... FOR UPDATE`, one statement each, in ascending id order,
  *before* the `transfers` insert, so opposite-direction transfers cannot deadlock and replays never take locks.
* **Ledger invariant**: `accounts.balance = SUM(ledger_entries.amount)` and every completed transfer has exactly two rows summing to 0.
* Business failures are recorded (`status = failed`) instead of raised, so they are not retried and replays are consistent.
