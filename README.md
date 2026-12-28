# LedgerCore Go — Double-Entry Clearing & Audit Engine

LedgerCore is a standard-library-only Go demonstration of a concurrent INR ledger, idempotent payment API, transactional outbox, retrying webhook workers, and live financial audit console. Amounts are represented exclusively as signed `int64` paise; no floating-point arithmetic is used in accounting.

## Capabilities

- Immutable double-entry journal: each completed transfer atomically appends one `DEBIT` and one `CREDIT` entry.
- Derived balances: account balances are calculated from journal entries, never stored as mutable balance fields.
- Fine-grained concurrency: both account mutexes are acquired in lexicographical `AccountID` order, preventing opposing-transfer lock cycles.
- Idempotency: a key transitions `IN_FLIGHT` → `COMPLETED`; concurrent duplicates wait for and receive the original transaction result.
- Financial checks: customer accounts cannot be overdrawn (the configured treasury/mint account is exempt); `AuditInvariantCheck` verifies global debit/credit equality and non-negative customer balances.
- Transactional outbox: the transaction, journal pair, and `PENDING` outbox event are appended under the same ledger critical section.
- Worker pool: configurable goroutines claim due events, simulate webhook settlement, apply exponential backoff, route exhausted events to `DLQ`, and replay DLQ events after recovery.
- HTTP API and dark-mode browser console with 800 ms refresh, ledger audit, transfer controls, and concurrency stress actions.

## Architecture

```text
 Browser Console (static/index.html)        HTTP clients
             |                                  |
             +----------------+-----------------+
                              v
                    net/http API (main.go)
                              |
                              v
                  Ledger Engine (engine/)
             +----------------+----------------+
             |                |                |
       Account locks     Idempotency      Journal + Outbox
       lexical order     IN_FLIGHT         DEBIT / CREDIT
             |                |                |
             +----------------+----------------+
                              |
                    Outbox Worker Pool
                       (worker/)
                              |
                 Simulated Settlement Hook
                              |
                Retry / Exponential Backoff
                       /          \
                  PROCESSED        DLQ -- Replay
```

## Concurrency and financial guarantees

### Integer money

All monetary values are integer paise (`int64`). For example, ₹500.00 is `50000`. The browser formats paise for display; API transfer amounts are supplied as `amount_paise`.

### Deadlock-free transfers

A transfer locks its source and destination accounts in ascending lexicographical ID order. Both directions therefore acquire the same lock sequence. Journal writes and outbox insertion are committed together while the engine's store mutex is held.

### Idempotency state machine

```text
 absent key -> IN_FLIGHT -> COMPLETED
                    |
           duplicate callers wait
                    |
           exact original transaction
```

The in-memory implementation guarantees idempotency within one process lifetime. It is not a distributed or crash-durable idempotency store.

### Outbox retry policy

Workers atomically claim due `PENDING` events. Failed deliveries are rescheduled with exponential delays (`base × 2^retryCount`); after the configured maximum of three retries, an event moves to `DLQ`. `ReplayDLQ()` resets DLQ events to `PENDING` for redelivery. This demo's downstream is simulated, not an external payment provider.

### Audit invariant

For the full journal, total `DEBIT` paise must equal total `CREDIT` paise. Each non-treasury account must have a non-negative derived balance. The `/api/state` endpoint returns the live audit result.

## HTTP endpoints

| Method | Endpoint | Purpose |
|---|---|---|
| GET | `/api/state` | Balances, latest entries, outbox counts, audit result |
| POST | `/api/transfer` | Idempotent transfer; requires `X-Idempotency-Key` header or `idempotency_key` JSON field |
| POST | `/api/stress/idempotency` | 100 concurrent identical ₹500 Alice → Bob requests |
| POST | `/api/stress/bidirectional` | 200 concurrent Alice ↔ Bob transfers |
| POST | `/api/outbox/failure` | `{"enabled":true}` simulates downstream outage; false restores service |
| POST | `/api/outbox/replay` | Restores downstream and requeues DLQ events |

Example transfer:

```bash
curl -X POST http://localhost:8080/api/transfer \
  -H 'Content-Type: application/json' \
  -H 'X-Idempotency-Key: payment-001' \
  -d '{"from_account_id":"alice","to_account_id":"bob","amount_paise":50000,"description":"Invoice payment"}'
```

## Run locally

Requires Go 1.22 or newer. No third-party Go modules are used.

```bash
go run .
```

Open <http://localhost:8080>. Demo accounts are funded on startup:

- `treasury` — system mint account
- `alice` — ₹50,000.00
- `bob` — ₹25,000.00
- `merchant_corp` — ₹10,000.00

Run all tests with the race detector:

```bash
go test -race -v ./...
```

Build:

```bash
go build -o ledgercore .
./ledgercore
```

## Docker

Build and run:

```bash
docker build -t ledgercore-go .
docker run --rm -p 8080:8080 ledgercore-go
```

Then visit <http://localhost:8080>.

## Project layout

```text
ledgercore-go/
├── engine/       # Double-entry ledger, audit, outbox storage primitives
├── models/       # Account, Transaction, LedgerEntry, OutboxEvent
├── worker/       # Concurrent outbox dispatch, retries, DLQ replay
├── static/       # Fintech audit dashboard
├── main.go       # HTTP server, seeded demo accounts, stress endpoints
├── main_test.go  # HTTP integration tests
├── Dockerfile
└── README.md
```

## Scope and production considerations

This is an in-memory reference implementation. Restarting the process resets accounts, journal, idempotency records, and outbox state. A production deployment should persist journal/outbox/idempotency state in a transactional database, use authenticated APIs and authorization, protect operational endpoints, add request limits/observability, and deliver webhooks with signed payloads and receiver-side idempotency. The Tailwind CDN is used for the dashboard presentation; Go application dependencies remain zero external modules.
