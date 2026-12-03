-- =====================================================================
-- Banking Transfer System - schema for CockroachDB v23.1
-- Run with:  python scripts/init_db.py
-- Note: do not put semicolons inside comments (init_db.py splits on them)
-- =====================================================================

CREATE DATABASE IF NOT EXISTS bank;
SET database = bank;

-- Every range is replicated 3 times (Raft). With 3 nodes the cluster keeps
-- quorum (2 of 3) when any single node is down.
ALTER DATABASE bank CONFIGURE ZONE USING num_replicas = 3;

-- ---------------------------------------------------------------------
-- customers
-- UUID primary keys are generated randomly, so inserts spread across the
-- whole key space (and across nodes) instead of hammering the last range
-- like a SERIAL / auto-increment key would.
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS customers (
    id          UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    name        TEXT        NOT NULL,
    email       TEXT        NOT NULL UNIQUE,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- ---------------------------------------------------------------------
-- accounts
-- balance is the current state, ledger_entries is the audit trail.
-- The CHECK constraint is the last line of defence against overdrafts.
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS accounts (
    id           UUID          PRIMARY KEY DEFAULT gen_random_uuid(),
    customer_id  UUID          NOT NULL REFERENCES customers (id),
    balance      DECIMAL(18,2) NOT NULL DEFAULT 0,
    currency     TEXT          NOT NULL DEFAULT 'EGP',
    status       TEXT          NOT NULL DEFAULT 'active',
    created_at   TIMESTAMPTZ   NOT NULL DEFAULT now(),
    CONSTRAINT accounts_balance_non_negative CHECK (balance >= 0),
    CONSTRAINT accounts_status_valid CHECK (status IN ('active', 'frozen', 'closed')),
    CONSTRAINT accounts_currency_valid CHECK (length(currency) = 3)
);
CREATE INDEX IF NOT EXISTS accounts_customer_idx ON accounts (customer_id);

-- ---------------------------------------------------------------------
-- transfers
-- The primary key is the client-generated idempotency key. Re-sending the
-- same transfer id can never create a second transfer.
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS transfers (
    id               UUID          PRIMARY KEY,
    from_account_id  UUID          NOT NULL REFERENCES accounts (id),
    to_account_id    UUID          NOT NULL REFERENCES accounts (id),
    amount           DECIMAL(18,2) NOT NULL,
    currency         TEXT          NOT NULL DEFAULT 'EGP',
    status           TEXT          NOT NULL DEFAULT 'pending',
    failure_reason   TEXT,
    created_at       TIMESTAMPTZ   NOT NULL DEFAULT now(),
    CONSTRAINT transfers_amount_positive CHECK (amount > 0),
    CONSTRAINT transfers_different_accounts CHECK (from_account_id <> to_account_id),
    CONSTRAINT transfers_status_valid CHECK (status IN ('pending', 'completed', 'failed'))
);
CREATE INDEX IF NOT EXISTS transfers_from_idx ON transfers (from_account_id, created_at DESC);
CREATE INDEX IF NOT EXISTS transfers_to_idx ON transfers (to_account_id, created_at DESC);

-- ---------------------------------------------------------------------
-- ledger_entries
-- Append-only double-entry log. A completed transfer has exactly two
-- rows (debit and credit) that sum to zero. Opening deposits have no
-- transfer. Invariant: accounts.balance = SUM(ledger_entries.amount).
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS ledger_entries (
    id           UUID          PRIMARY KEY DEFAULT gen_random_uuid(),
    transfer_id  UUID          REFERENCES transfers (id),
    account_id   UUID          NOT NULL REFERENCES accounts (id),
    entry_type   TEXT          NOT NULL,
    amount       DECIMAL(18,2) NOT NULL,
    created_at   TIMESTAMPTZ   NOT NULL DEFAULT now(),
    CONSTRAINT ledger_entry_type_valid CHECK (entry_type IN ('opening', 'transfer_debit', 'transfer_credit')),
    CONSTRAINT ledger_amount_nonzero CHECK (amount <> 0)
);
CREATE INDEX IF NOT EXISTS ledger_account_idx ON ledger_entries (account_id, created_at DESC);
CREATE INDEX IF NOT EXISTS ledger_transfer_idx ON ledger_entries (transfer_id);
