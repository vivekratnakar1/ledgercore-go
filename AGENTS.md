# AGENTS.md — LedgerCore Go

## Project purpose

LedgerCore is a standard-library-only Go demonstration of an INR double-entry ledger, concurrent idempotent transfers, a transactional outbox with retry/DLQ processing, HTTP APIs, and a browser audit console.

## Non-negotiable engineering rules

1. **Money is integer minor units.** Represent all monetary values as `int64` paise. Never use `float32` or `float64` for ledger amounts, balances, transfer validation, or accounting totals. Convert to INR strings only at presentation boundaries.
2. **Double-entry integrity.** A completed transfer appends exactly one `DEBIT` entry for the source and one `CREDIT` entry for the destination, with the same positive amount and transaction ID. Do not mutate or cache account balances as the source of truth; derive balances from ledger entries.
3. **Deterministic account locking.** When locking two accounts, acquire their mutexes in ascending lexicographical `AccountID` order and release them safely. Never lock source then destination based on transfer direction.
4. **Idempotency.** A key may have one in-flight execution. Concurrent duplicate callers must wait for or receive the exact original transaction; they must not create extra debits, credits, transactions, or outbox events. Preserve the `IN_FLIGHT` → `COMPLETED` lifecycle.
5. **Atomic transaction/outbox behavior.** A completed transfer and its two journal entries must be committed consistently with its outbox event. Do not publish an event for a rejected transfer.
6. **Audit invariants.** Total system debit paise must equal total credit paise. Non-treasury/customer account balances must not be negative. Keep the treasury exemption explicit.
7. **Outbox delivery.** Worker claims and state transitions must be concurrency-safe. Retry with bounded exponential backoff, move exhausted events to `DLQ`, and support replay after downstream recovery. Avoid processing the same event concurrently.
8. **Zero Go external dependencies.** Use only the Go standard library. Do not add third-party modules or tools to `go.mod`/`go.sum`. The dashboard currently uses Tailwind's CDN for browser styling; this is not a Go module dependency and should be called out if offline operation is discussed.
9. **HTTP safety and clarity.** Validate request bodies, positive amounts, account IDs, and idempotency keys. Return useful HTTP status codes and JSON responses. Keep operational behavior explicit.
10. **Concurrency-safe changes.** Protect shared state with appropriate mutexes/atomics/channels. Avoid lock-order inversions. Prefer deterministic tests and bounded waits over sleeps where practical.

## Architecture boundaries

- `models/`: shared data structures (`Account`, `LedgerEntry`, `Transaction`, `OutboxEvent`); no transport or worker orchestration.
- `engine/`: in-memory ledger, account locking, idempotency, balance derivation, audit invariants, and outbox state primitives.
- `worker/`: concurrent outbox polling/dispatch, simulated downstream failure, retry/backoff, DLQ routing, and replay; call engine APIs rather than modifying engine internals.
- `main.go`: HTTP composition root, demo seeding, handlers, and stress-test endpoints.
- `static/`: browser-only dashboard; call documented HTTP endpoints and do not duplicate accounting logic in JavaScript.
- `*_test.go`: package-level unit and integration tests. Keep race-sensitive scenarios covered.

## Coding conventions

- Format all Go code with `gofmt`.
- Keep exported identifiers documented and errors descriptive.
- Prefer context-aware HTTP handling and bounded concurrency for new endpoints.
- Do not log secrets or idempotency payloads containing sensitive data.
- Keep the in-memory/demonstration scope explicit; do not claim crash durability or distributed guarantees.
- Update `README.md` and `CODEX_EVIDENCE_PACK.md` when architecture, endpoints, guarantees, or verification results materially change.

## Required verification commands

Run from the repository root:

```bash
gofmt -w ./*.go ./models ./engine ./worker
go test -race -v ./...
go build -o ledgercore .
```

Remove the generated `ledgercore` binary after build verification if it is not intentionally being packaged. Start the local server with:

```bash
go run .
```

Then open `http://localhost:8080`.

## Change checklist

- [ ] Monetary values remain `int64` paise end-to-end.
- [ ] Account locks are acquired in lexicographical order.
- [ ] Duplicate idempotency keys cannot double-charge.
- [ ] Completed transfers contain balanced debit/credit entries and one outbox event.
- [ ] Customer balances cannot become negative.
- [ ] Outbox retry, DLQ, and replay behavior remain race-safe.
- [ ] `go test -race -v ./...` passes.
- [ ] `go build` succeeds and no compiled artifact is unintentionally committed.
- [ ] README/evidence documentation reflects the actual implementation and verification.
