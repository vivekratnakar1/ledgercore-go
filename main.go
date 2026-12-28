package main

import (
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"sort"
	"strings"
	"sync"
	"time"

	"ledgercore-go/engine"
	"ledgercore-go/models"
	"ledgercore-go/worker"
)

type app struct {
	ledger  *engine.LedgerEngine
	workers *worker.Pool
}
type transferRequest struct {
	FromAccountID  string `json:"from_account_id"`
	ToAccountID    string `json:"to_account_id"`
	AmountPaise    int64  `json:"amount_paise"`
	Description    string `json:"description"`
	IdempotencyKey string `json:"idempotency_key"`
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
func inr(paise int64) string {
	sign := ""
	if paise < 0 {
		sign = "-"
		paise = -paise
	}
	return fmt.Sprintf("%s₹%d.%02d", sign, paise/100, paise%100)
}
func newApp() *app {
	e := engine.NewLedgerEngine("treasury")
	accounts := []models.Account{{ID: "treasury", OwnerName: "System Mint", Currency: "INR"}, {ID: "alice", OwnerName: "Alice", Currency: "INR"}, {ID: "bob", OwnerName: "Bob", Currency: "INR"}, {ID: "merchant_corp", OwnerName: "Merchant Corporation", Currency: "INR"}}
	for _, a := range accounts {
		if err := e.CreateAccount(a); err != nil {
			panic(err)
		}
	}
	for _, seed := range []struct {
		key, to string
		amount  int64
	}{{"seed-alice", "alice", 5_000_000}, {"seed-bob", "bob", 2_500_000}, {"seed-merchant", "merchant_corp", 1_000_000}} {
		if tx := e.Transfer(seed.key, "treasury", seed.to, seed.amount, "Demo account funding"); tx.Status != engine.Completed {
			panic(tx.Description)
		}
	}
	p := worker.NewOutboxWorkerPool(e, worker.Config{Workers: 4, MaxRetries: 3, BaseBackoff: 250 * time.Millisecond, PollInterval: 50 * time.Millisecond})
	p.Start()
	return &app{ledger: e, workers: p}
}
func (a *app) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /", func(w http.ResponseWriter, r *http.Request) { http.ServeFile(w, r, "static/index.html") })
	mux.HandleFunc("GET /api/state", a.state)
	mux.HandleFunc("POST /api/transfer", a.transfer)
	mux.HandleFunc("POST /api/stress/idempotency", a.stressIdempotency)
	mux.HandleFunc("POST /api/stress/bidirectional", a.stressBidirectional)
	mux.HandleFunc("POST /api/outbox/failure", a.outboxFailure)
	mux.HandleFunc("POST /api/outbox/replay", a.outboxReplay)
	return mux
}
func (a *app) state(w http.ResponseWriter, r *http.Request) {
	balances := make([]map[string]any, 0)
	for _, account := range a.ledger.Accounts() {
		b, _ := a.ledger.Balance(account.ID)
		balances = append(balances, map[string]any{"account": account, "balance_paise": b, "balance_inr": inr(b)})
	}
	entries := a.ledger.Entries()
	if len(entries) > 30 {
		entries = entries[len(entries)-30:]
	}
	for i, j := 0, len(entries)-1; i < j; i, j = i+1, j-1 {
		entries[i], entries[j] = entries[j], entries[i]
	}
	counts := a.ledger.OutboxCounts()
	audit := a.ledger.AuditInvariantCheck()
	writeJSON(w, http.StatusOK, map[string]any{"accounts": balances, "recent_entries": entries, "outbox": counts, "audit_passed": audit == nil, "audit_error": errorString(audit), "invariant": "Total Debits == Total Credits", "downstream_failure": a.workers.DownstreamFailure()})
}
func errorString(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}
func (a *app) transfer(w http.ResponseWriter, r *http.Request) {
	var req transferRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, 400, map[string]string{"error": "invalid JSON"})
		return
	}
	if key := strings.TrimSpace(r.Header.Get("X-Idempotency-Key")); key != "" {
		req.IdempotencyKey = key
	}
	if req.IdempotencyKey == "" {
		writeJSON(w, 400, map[string]string{"error": "X-Idempotency-Key header or idempotency_key is required"})
		return
	}
	tx := a.ledger.Transfer(req.IdempotencyKey, req.FromAccountID, req.ToAccountID, req.AmountPaise, req.Description)
	status := http.StatusOK
	if tx.Status == engine.Failed {
		status = http.StatusUnprocessableEntity
	}
	writeJSON(w, status, tx)
}
func (a *app) stressIdempotency(w http.ResponseWriter, r *http.Request) {
	before, _ := a.ledger.Balance("alice")
	key := fmt.Sprintf("stress-idempotency-%d", time.Now().UnixNano())
	const n = 100
	var wg sync.WaitGroup
	results := make(chan models.Transaction, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			results <- a.ledger.Transfer(key, "alice", "bob", 50_000, "100-way idempotency stress")
		}()
	}
	wg.Wait()
	close(results)
	var tx models.Transaction
	count := 0
	identical := true
	for result := range results {
		count++
		if tx.ID == "" {
			tx = result
		} else if tx.ID != result.ID {
			identical = false
		}
	}
	after, _ := a.ledger.Balance("alice")
	writeJSON(w, 200, map[string]any{"requests": n, "same_transaction": identical, "transaction": tx, "alice_before_paise": before, "alice_after_paise": after, "alice_deducted_paise": before - after, "expected_deduction_paise": int64(50_000), "audit_passed": a.ledger.AuditInvariantCheck() == nil})
}
func (a *app) stressBidirectional(w http.ResponseWriter, r *http.Request) {
	beforeA, _ := a.ledger.Balance("alice")
	beforeB, _ := a.ledger.Balance("bob")
	const n = 200
	var wg sync.WaitGroup
	failed := make(chan models.Transaction, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			from, to := "alice", "bob"
			if i%2 == 1 {
				from, to = to, from
			}
			tx := a.ledger.Transfer(fmt.Sprintf("stress-bidir-%d-%d", time.Now().UnixNano(), i), from, to, 100, "bidirectional stress")
			if tx.Status != engine.Completed {
				failed <- tx
			}
		}(i)
	}
	wg.Wait()
	close(failed)
	failures := make([]models.Transaction, 0)
	for tx := range failed {
		failures = append(failures, tx)
	}
	afterA, _ := a.ledger.Balance("alice")
	afterB, _ := a.ledger.Balance("bob")
	writeJSON(w, 200, map[string]any{"requests": n, "completed": n - len(failures), "failed": failures, "alice_before_paise": beforeA, "bob_before_paise": beforeB, "alice_after_paise": afterA, "bob_after_paise": afterB, "combined_before_paise": beforeA + beforeB, "combined_after_paise": afterA + afterB, "money_conserved": beforeA+beforeB == afterA+afterB, "audit_passed": a.ledger.AuditInvariantCheck() == nil})
}
func (a *app) outboxFailure(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Enabled bool `json:"enabled"`
	}
	_ = json.NewDecoder(r.Body).Decode(&req)
	a.workers.SetDownstreamFailure(req.Enabled)
	writeJSON(w, 200, map[string]any{"downstream_failure": req.Enabled})
}
func (a *app) outboxReplay(w http.ResponseWriter, r *http.Request) {
	a.workers.SetDownstreamFailure(false)
	n := a.workers.ReplayDLQ()
	writeJSON(w, 200, map[string]any{"replayed": n, "downstream_failure": false})
}

func main() {
	a := newApp()
	defer a.workers.Stop()
	addr := os.Getenv("ADDR")
	if addr == "" {
		addr = ":8080"
	}
	log.Printf("LedgerCore clearing console listening on %s", addr)
	log.Fatal(http.ListenAndServe(addr, a.handler()))
}

// Keep deterministic output ordering in tests/tools that inspect account snapshots.
var _ = sort.Strings
