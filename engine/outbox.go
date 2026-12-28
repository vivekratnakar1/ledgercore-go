package engine

import (
	"time"

	"ledgercore-go/models"
)

// Accounts returns a stable snapshot of account metadata.
func (e *LedgerEngine) Accounts() []models.Account {
	e.mu.RLock()
	defer e.mu.RUnlock()
	out := make([]models.Account, 0, len(e.accounts))
	for _, a := range e.accounts {
		out = append(out, a.account)
	}
	return out
}

// ClaimOutbox atomically claims one due event for a worker.
func (e *LedgerEngine) ClaimOutbox(now time.Time) (models.OutboxEvent, bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	for i := range e.outbox {
		ev := &e.outbox[i]
		if ev.Status == "PENDING" && !ev.NextRetryAt.After(now) {
			ev.Status = "PROCESSING"
			return *ev, true
		}
	}
	return models.OutboxEvent{}, false
}

// FinishOutbox records a delivery outcome while preserving event identity/payload.
func (e *LedgerEngine) FinishOutbox(eventID, status, lastError string, retryCount int, next time.Time) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	for i := range e.outbox {
		if e.outbox[i].EventID == eventID {
			e.outbox[i].Status = status
			e.outbox[i].LastError = lastError
			e.outbox[i].RetryCount = retryCount
			e.outbox[i].NextRetryAt = next
			return true
		}
	}
	return false
}

// ReplayDeadLetters requeues all DLQ events after downstream recovery.
func (e *LedgerEngine) ReplayDeadLetters() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	now := time.Now().UTC()
	count := 0
	for i := range e.outbox {
		if e.outbox[i].Status == "DLQ" {
			e.outbox[i].Status = "PENDING"
			e.outbox[i].RetryCount = 0
			e.outbox[i].LastError = ""
			e.outbox[i].NextRetryAt = now
			count++
		}
	}
	return count
}

func (e *LedgerEngine) OutboxCounts() map[string]int {
	counts := map[string]int{"PENDING": 0, "PROCESSING": 0, "PROCESSED": 0, "DLQ": 0}
	for _, ev := range e.OutboxEvents() {
		counts[ev.Status]++
	}
	return counts
}
