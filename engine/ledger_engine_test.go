package engine

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"ledgercore-go/models"
)

func testEngine(t *testing.T) *LedgerEngine {
	t.Helper()
	e := NewLedgerEngine("TREASURY")
	for _, a := range []models.Account{{ID: "A", OwnerName: "Alice", Currency: "INR"}, {ID: "B", OwnerName: "Bob", Currency: "INR"}, {ID: "TREASURY", OwnerName: "System", Currency: "INR"}} {
		if err := e.CreateAccount(a); err != nil {
			t.Fatal(err)
		}
	}
	if tx := e.Transfer("seed", "TREASURY", "A", 1_000_000, "initial funding"); tx.Status != Completed {
		t.Fatalf("seed failed: %+v", tx)
	}
	if tx := e.Transfer("seed-b", "TREASURY", "B", 1_000_000, "initial funding"); tx.Status != Completed {
		t.Fatalf("seed B failed: %+v", tx)
	}
	return e
}

func TestBidirectionalTransfersNoDeadlockAndConserve(t *testing.T) {
	e := testEngine(t)
	beforeA, _ := e.Balance("A")
	beforeB, _ := e.Balance("B")
	const n = 100
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(2)
		go func(i int) {
			defer wg.Done()
			tx := e.Transfer(fmt.Sprintf("a-b-%d", i), "A", "B", 100, "concurrent A to B")
			if tx.Status != Completed {
				t.Errorf("A->B failed: %+v", tx)
			}
		}(i)
		go func(i int) {
			defer wg.Done()
			tx := e.Transfer(fmt.Sprintf("b-a-%d", i), "B", "A", 100, "concurrent B to A")
			if tx.Status != Completed {
				t.Errorf("B->A failed: %+v", tx)
			}
		}(i)
	}
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("bidirectional transfers deadlocked or timed out")
	}
	a, _ := e.Balance("A")
	b, _ := e.Balance("B")
	if a+b != beforeA+beforeB {
		t.Fatalf("money not conserved: before=%d after=%d", beforeA+beforeB, a+b)
	}
	if err := e.AuditInvariantCheck(); err != nil {
		t.Fatal(err)
	}
	t.Logf("PASS: %d transfers completed; A=%d B=%d; conserved total=%d", 2*n, a, b, a+b)
}

func TestIdempotencyUnderRace(t *testing.T) {
	e := testEngine(t)
	before, _ := e.Balance("A")
	const n = 50
	var wg sync.WaitGroup
	results := make(chan models.Transaction, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); results <- e.Transfer("same-key", "A", "B", 25_000, "one logical payment") }()
	}
	wg.Wait()
	close(results)
	var first models.Transaction
	for tx := range results {
		if first.ID == "" {
			first = tx
		}
		if tx != first {
			t.Fatalf("duplicate did not return exact original transaction: first=%+v got=%+v", first, tx)
		}
	}
	a, _ := e.Balance("A")
	if a != before-25_000 {
		t.Fatalf("expected one deduction: before=%d after=%d", before, a)
	}
	if len(e.OutboxEvents()) != 3 {
		t.Fatalf("expected exactly one new outbox event, got %d", len(e.OutboxEvents()))
	}
	if err := e.AuditInvariantCheck(); err != nil {
		t.Fatal(err)
	}
	t.Logf("PASS: %d concurrent duplicates returned transaction %s; one debit and one outbox event", n, first.ID)
}

func TestInsufficientFundsAndAudit(t *testing.T) {
	e := testEngine(t)
	before, _ := e.Balance("A")
	tx := e.Transfer("too-large", "A", "B", before+1, "must fail")
	if tx.Status != Failed {
		t.Fatalf("expected FAILED, got %+v", tx)
	}
	after, _ := e.Balance("A")
	if after != before {
		t.Fatalf("failed transfer changed balance: %d -> %d", before, after)
	}
	if len(e.OutboxEvents()) != 2 {
		t.Fatalf("failed transfer must not enqueue outbox event")
	}
	if err := e.AuditInvariantCheck(); err != nil {
		t.Fatal(err)
	}
	t.Logf("PASS: insufficient funds rejected; balances unchanged; audit invariant holds")
}
