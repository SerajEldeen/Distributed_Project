"""
Locust load test.

    pip install locust
    # web UI:   locust -f loadtest/locustfile.py --host http://localhost:8000
    # headless: locust -f loadtest/locustfile.py --host http://localhost:8000 \
    #                  --headless -u 100 -r 20 -t 60s --csv results/load

Traffic mix (per simulated user)
    10 x POST /transfers         random pair of accounts, fresh transfer_id
     3 x GET  /accounts/{id}     balance lookup
     1 x GET  /accounts/{id}/ledger
   ~5% of transfers are immediately re-sent with the SAME transfer_id to prove
   idempotency under load (the replay must come back 200 and replayed=true).

Environment variables
    HOT_ACCOUNTS=N   use only N accounts -> heavy contention (shows serialization retries)
    DUP_RATE=0.05    probability of re-sending a transfer

Success = 201 / 200, or 422 with status "failed" (a valid business outcome, e.g. insufficient funds).
Anything else (5xx, timeouts, 409) is counted as a failure.

Watch the nodes while it runs:
    CockroachDB admin UI  http://localhost:8080  (SQL statements / Replicas per node)
    HAProxy stats         http://localhost:8404  (sessions per server)
"""
import os
import random
import uuid

from locust import HttpUser, between, task

HOT = int(os.getenv("HOT_ACCOUNTS", "0"))
DUP_RATE = float(os.getenv("DUP_RATE", "0.05"))
ACCOUNTS: list = []


def load_accounts(client):
    if ACCOUNTS:
        return
    r = client.get("/accounts", params={"limit": 1000}, name="/accounts (setup)")
    ids = [a["id"] for a in r.json() if a["status"] == "active"]
    ids = list(dict.fromkeys(ids))  # users start concurrently: replace (never extend) and de-duplicate
    ACCOUNTS[:] = ids[:HOT] if HOT else ids


class BankUser(HttpUser):
    wait_time = between(0.0, 0.2)

    def on_start(self):
        load_accounts(self.client)

    def _send(self, body, name, expect_replay=False):
        with self.client.post("/transfers", json=body, name=name, catch_response=True) as r:
            if r.status_code in (200, 201):
                if expect_replay and not r.json().get("replayed"):
                    r.failure("duplicate send was not recognised as a replay")
                else:
                    r.success()
            elif r.status_code == 422 and r.json().get("status") == "failed":
                r.success()
            else:
                r.failure(f"HTTP {r.status_code}: {r.text[:120]}")

    @task(10)
    def transfer(self):
        src, dst = random.sample(ACCOUNTS, 2)
        body = {
            "transfer_id": str(uuid.uuid4()),
            "from_account_id": src,
            "to_account_id": dst,
            "amount": f"{random.uniform(1, 50):.2f}",
        }
        self._send(body, "POST /transfers")
        if random.random() < DUP_RATE:
            self._send(body, "POST /transfers (duplicate send)", expect_replay=True)

    @task(3)
    def balance(self):
        self.client.get(f"/accounts/{random.choice(ACCOUNTS)}", name="GET /accounts/{id}")

    @task(1)
    def ledger(self):
        self.client.get(f"/accounts/{random.choice(ACCOUNTS)}/ledger", name="GET /accounts/{id}/ledger")
