package worker

import (
	"testing"
	"time"

	"ledgercore-go/engine"
	"ledgercore-go/models"
)

func newWorkerFixture(t *testing.T, cfg Config) (*engine.LedgerEngine, *Pool) {
	t.Helper()
	e := engine.NewLedgerEngine("treasury")
	for _, a := range []models.Account{{ID: "treasury", Currency: "INR"}, {ID: "alice", Currency: "INR"}, {ID: "bob", Currency: "INR"}} {
		if err := e.CreateAccount(a); err != nil {
			t.Fatal(err)
		}
	}
	if tx := e.Transfer("seed", "treasury", "alice", 100000, "seed"); tx.Status != engine.Completed {
		t.Fatal(tx)
	}
	p := NewOutboxWorkerPool(e, cfg)
	p.Start()
	t.Cleanup(p.Stop)
	return e, p
}
func waitFor(t *testing.T, e *engine.LedgerEngine, status string, count int) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if e.OutboxCounts()[status] >= count {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %d %s events; counts=%v", count, status, e.OutboxCounts())
}
func TestRetriesBackoffAndDLQ(t *testing.T) {
	e, p := newWorkerFixture(t, Config{Workers: 4, MaxRetries: 3, BaseBackoff: 20 * time.Millisecond, PollInterval: 2 * time.Millisecond})
	p.SetDownstreamFailure(true)
	initial := e.OutboxEvents()[0]
	// Observe the first failed attempt before its scheduled retry becomes due.
	var firstRetry models.OutboxEvent
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		for _, ev := range e.OutboxEvents() {
			if ev.EventID == initial.EventID && ev.RetryCount >= 1 && ev.Status == "PENDING" {
				firstRetry = ev
				break
			}
		}
		if firstRetry.RetryCount > 0 {
			break
		}
		time.Sleep(time.Millisecond)
	}
	if firstRetry.RetryCount != 1 || !firstRetry.NextRetryAt.After(time.Now()) {
		t.Fatalf("expected first retry to be scheduled in the future, got %+v", firstRetry)
	}
	waitFor(t, e, "DLQ", 1)
	var final models.OutboxEvent
	for _, ev := range e.OutboxEvents() {
		if ev.EventID == initial.EventID {
			final = ev
		}
	}
	if final.RetryCount != 3 || final.Status != "DLQ" {
		t.Fatalf("expected DLQ after 3 retries, got %+v", final)
	}
	if final.NextRetryAt.IsZero() { /* terminal events need no next retry */
	} else {
		t.Fatalf("DLQ event unexpectedly scheduled: %v", final.NextRetryAt)
	}
	t.Logf("PASS: first retry scheduled at %s; retry count=%d; event routed to DLQ", firstRetry.NextRetryAt.Format(time.RFC3339Nano), final.RetryCount)
}
func TestReplayDLQAfterRecovery(t *testing.T) {
	e, p := newWorkerFixture(t, Config{Workers: 3, MaxRetries: 2, BaseBackoff: 5 * time.Millisecond, PollInterval: 2 * time.Millisecond})
	p.SetDownstreamFailure(true)
	waitFor(t, e, "DLQ", 1)
	p.SetDownstreamFailure(false)
	if n := p.ReplayDLQ(); n != 1 {
		t.Fatalf("expected 1 replayed event, got %d", n)
	}
	waitFor(t, e, "PROCESSED", 1)
	t.Logf("PASS: DLQ replayed and delivered after downstream recovery")
}
