# ERD - Banking Transfer System

![ERD](erd.png)

Same diagram as Mermaid (rendered automatically by GitHub):

```mermaid
erDiagram
    customers ||--o{ accounts : owns
    accounts  ||--o{ transfers : "sends (from_account_id)"
    accounts  ||--o{ transfers : "receives (to_account_id)"
    accounts  ||--o{ ledger_entries : "history"
    transfers ||--o{ ledger_entries : "debit + credit"

    customers {
        UUID id PK
        TEXT name
        TEXT email UK
        TIMESTAMPTZ created_at
    }
    accounts {
        UUID id PK
        UUID customer_id FK
        DECIMAL balance "CHECK >= 0"
        TEXT currency
        TEXT status "active|frozen|closed"
        TIMESTAMPTZ created_at
    }
    transfers {
        UUID id PK "client-generated idempotency key"
        UUID from_account_id FK
        UUID to_account_id FK
        DECIMAL amount "CHECK > 0"
        TEXT currency
        TEXT status "pending|completed|failed"
        TEXT failure_reason
        TIMESTAMPTZ created_at
    }
    ledger_entries {
        UUID id PK
        UUID transfer_id FK "NULL for opening deposits"
        UUID account_id FK
        TEXT entry_type "opening|transfer_debit|transfer_credit"
        DECIMAL amount "signed, non-zero"
        TIMESTAMPTZ created_at
    }
```
