"""
Node-failure demo (assignment: "take down a node while the app is running").

    python scripts/failover_demo.py                       # auto: stop roach2 at 15s, restart at 40s, end at 60s
    python scripts/failover_demo.py --node roach3 --kill-at 10 --restart-at 35 --duration 50
    python scripts/failover_demo.py --manual              # you stop/start the node yourself

Run it from the repo root (it calls `docker compose stop/start <node>`).
The API must already be running (uvicorn api:app).

What it does
  * N worker threads send transfers continuously.
  * Every transfer has its own transfer_id. If a request fails (503 / timeout / connection error)
    the CLIENT re-sends the SAME id up to --client-retries times. That is safe because the API is idempotent.
  * Per second it records: ok, failed (after client retries), p95 latency, and which CockroachDB
    node served each request (served_by_node).
  * At the end it prints the timeline, writes failover_results.csv and checks /admin/integrity.
"""
import argparse
import csv
import random
import subprocess
import threading
import time
import uuid
from collections import Counter, defaultdict

import requests

ap = argparse.ArgumentParser()
ap.add_argument("--api", default="http://localhost:8000")
ap.add_argument("--node", default="roach2", help="docker compose service to stop")
ap.add_argument("--workers", type=int, default=16)
ap.add_argument("--duration", type=int, default=60)
ap.add_argument("--kill-at", type=int, default=15)
ap.add_argument("--restart-at", type=int, default=40)
ap.add_argument("--client-retries", type=int, default=5)
ap.add_argument("--manual", action="store_true", help="do not call docker, just print markers")
ap.add_argument("--out", default="failover_results.csv")
args = ap.parse_args()
API = args.api.rstrip("/")

lock = threading.Lock()
per_sec = defaultdict(lambda: {"ok": 0, "failed": 0, "lat": [], "nodes": Counter(), "client_retries": 0})
events = []
stop_flag = threading.Event()
T0 = time.time()


def now():
    return time.time() - T0


def worker(accounts):
    s = requests.Session()
    while not stop_flag.is_set():
        src, dst = random.sample(accounts, 2)
        body = {"transfer_id": str(uuid.uuid4()), "from_account_id": src, "to_account_id": dst,
                "amount": f"{random.uniform(1, 20):.2f}"}
        t_start = time.time()
        node, ok, tries = None, False, 0
        for attempt in range(args.client_retries + 1):
            tries = attempt
            try:
                r = s.post(API + "/transfers", json=body, timeout=15)
                if r.status_code in (200, 201) or (r.status_code == 422 and r.json().get("status") == "failed"):
                    ok, node = True, r.json().get("served_by_node")
                    break
            except requests.RequestException:
                pass
            time.sleep(min(2.0, 0.2 * 2 ** attempt))  # client backoff, same transfer_id
        sec = int(now())
        with lock:
            b = per_sec[sec]
            b["ok" if ok else "failed"] += 1
            b["lat"].append(time.time() - t_start)
            b["client_retries"] += tries
            if node is not None:
                b["nodes"][node] += 1


def docker(action):
    if args.manual:
        print(f"\n>>> now run:  docker compose {action} {args.node}")
        return
    subprocess.run(["docker", "compose", action, args.node], check=False, capture_output=True)


def p95(xs):
    xs = sorted(xs)
    return xs[int(0.95 * (len(xs) - 1))] if xs else 0.0


def main():
    accts = [a["id"] for a in requests.get(API + "/accounts", params={"limit": 200}, timeout=30).json()]
    if len(accts) < 2:
        raise SystemExit("no accounts - run python scripts/init_db.py first")
    before = requests.get(API + "/admin/integrity", timeout=120).json()
    threads = [threading.Thread(target=worker, args=(accts,), daemon=True) for _ in range(args.workers)]
    for t in threads:
        t.start()
    killed = restarted = False
    while now() < args.duration:
        if not killed and now() >= args.kill_at:
            events.append((int(now()), f"STOP {args.node}"))
            print(f"[{now():5.1f}s] stopping {args.node}")
            docker("stop")
            killed = True
        if killed and not restarted and now() >= args.restart_at:
            events.append((int(now()), f"START {args.node}"))
            print(f"[{now():5.1f}s] starting {args.node}")
            docker("start")
            restarted = True
        time.sleep(0.2)
    stop_flag.set()
    for t in threads:
        t.join(timeout=30)

    ev = dict(events)
    print(f"\n{'sec':>4} {'ok':>5} {'failed':>6} {'retried':>7} {'p95 ms':>7}  nodes serving (id:count)   event")
    rows = []
    for sec in range(args.duration):
        b = per_sec[sec]
        nodes = " ".join(f"{k}:{v}" for k, v in sorted(b["nodes"].items()))
        print(f"{sec:>4} {b['ok']:>5} {b['failed']:>6} {b['client_retries']:>7} {p95(b['lat']) * 1000:>7.0f}  {nodes:<26} {ev.get(sec, '')}")
        rows.append([sec, b["ok"], b["failed"], b["client_retries"], round(p95(b["lat"]) * 1000), nodes, ev.get(sec, "")])
    with open(args.out, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["second", "ok", "failed_after_client_retries", "client_retries", "p95_ms", "nodes", "event"])
        w.writerows(rows)

    tot_ok = sum(b["ok"] for b in per_sec.values())
    tot_fail = sum(b["failed"] for b in per_sec.values())
    print(f"\nTOTAL ok={tot_ok} failed={tot_fail}  ({100 * tot_ok / max(1, tot_ok + tot_fail):.2f}% success)")
    print(f"results written to {args.out}")
    after = requests.get(API + "/admin/integrity", timeout=120).json()
    print(f"integrity: ok={after['ok']} total_balance before={before['total_balance']} after={after['total_balance']}"
          f" (transfers only move money, so these must match)")
    print(f"details: {after}")


if __name__ == "__main__":
    main()
