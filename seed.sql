-- =====================================================================
-- Sample data (safe to run more than once)
-- Result: 102 customers, 202 accounts, 10000 EGP in each bulk account
-- =====================================================================
SET database = bank;

-- Two named customers with fixed ids, handy for curl demos
INSERT INTO customers (id, name, email) VALUES
    ('11111111-1111-4111-8111-111111111111', 'Alice', 'alice@example.com'),
    ('22222222-2222-4222-8222-222222222222', 'Bob',   'bob@example.com')
ON CONFLICT DO NOTHING;

INSERT INTO accounts (id, customer_id, balance, currency) VALUES
    ('aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa', '11111111-1111-4111-8111-111111111111', 5000.00, 'EGP'),
    ('bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb', '22222222-2222-4222-8222-222222222222', 2500.00, 'EGP')
ON CONFLICT DO NOTHING;

-- 100 bulk customers
INSERT INTO customers (name, email)
SELECT 'Customer ' || i::TEXT, 'customer' || i::TEXT || '@example.com'
FROM generate_series(1, 100) AS g(i)
ON CONFLICT (email) DO NOTHING;

-- Two accounts for each bulk customer (customers that have none yet)
INSERT INTO accounts (customer_id, balance, currency)
SELECT c.id, 10000.00, 'EGP'
FROM customers c, generate_series(1, 2) AS g(n)
WHERE c.email LIKE 'customer%@example.com'
  AND NOT EXISTS (SELECT 1 FROM accounts a WHERE a.customer_id = c.id);

-- Opening-balance ledger rows so that balance = SUM(ledger) holds from day one
INSERT INTO ledger_entries (account_id, entry_type, amount)
SELECT a.id, 'opening', a.balance
FROM accounts a
WHERE a.balance > 0
  AND NOT EXISTS (SELECT 1 FROM ledger_entries l WHERE l.account_id = a.id);
