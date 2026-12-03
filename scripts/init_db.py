"""
Create the schema and load the seed data through HAProxy.

    python scripts/init_db.py            # create schema + seed (safe to re-run)
    python scripts/init_db.py --reset    # DROP the bank database first (deletes all data)
    python scripts/init_db.py --no-seed  # schema only

Uses ADMIN_DSN (default: root@localhost:26257/defaultdb, insecure).
"""
import os
import sys
import time
from pathlib import Path

import psycopg

ROOT = Path(__file__).resolve().parent.parent
ADMIN_DSN = os.getenv("ADMIN_DSN", "postgresql://root@localhost:26258/bank?sslmode=disable")


def statements(path: Path):
    """Split a .sql file into statements (comments stripped, no ';' allowed in comments)."""
    for chunk in path.read_text().split(";"):
        lines = [ln for ln in chunk.splitlines() if not ln.strip().startswith("--")]
        stmt = "\n".join(lines).strip()
        if stmt:
            yield stmt


def connect(retries=30):
    for i in range(retries):
        try:
            return psycopg.connect(ADMIN_DSN, autocommit=True, connect_timeout=5)
        except psycopg.OperationalError as e:
            print(f"waiting for cluster ({i + 1}/{retries}): {str(e).strip()[:80]}")
            time.sleep(2)
    sys.exit("could not connect to the cluster - is `docker compose up -d` running?")


def main():
    conn = connect()
    if "--reset" in sys.argv:
        print("dropping database bank ...")
        conn.execute("DROP DATABASE IF EXISTS bank CASCADE")
    files = ["schema.sql"] + ([] if "--no-seed" in sys.argv else ["seed.sql"])
    for f in files:
        n = 0
        for stmt in statements(ROOT / f):
            conn.execute(stmt)
            n += 1
        print(f"{f}: {n} statements OK")
    row = conn.execute(
        "SELECT (SELECT COUNT(*) FROM customers), (SELECT COUNT(*) FROM accounts)"
    ).fetchone()
    print(f"customers={row[0]} accounts={row[1]}")
    conn.close()


if __name__ == "__main__":
    main()
