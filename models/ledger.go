// Package models contains the immutable value types used by the ledger.
package models

import "time"

type Account struct {
	ID        string    `json:"id"`
	OwnerName string    `json:"owner_name"`
	Currency  string    `json:"currency"`
	CreatedAt time.Time `json:"created_at"`
}

type LedgerEntry struct {
	EntryID       string    `json:"entry_id"`
	TransactionID string    `json:"transaction_id"`
	AccountID     string    `json:"account_id"`
	Type          string    `json:"type"` // DEBIT or CREDIT
	AmountPaise   int64     `json:"amount_paise"`
	CreatedAt     time.Time `json:"created_at"`
}

type Transaction struct {
	ID             string    `json:"id"`
	IdempotencyKey string    `json:"idempotency_key"`
	FromAccountID  string    `json:"from_account_id"`
	ToAccountID    string    `json:"to_account_id"`
	AmountPaise    int64     `json:"amount_paise"`
	Status         string    `json:"status"` // COMPLETED or FAILED
	Description    string    `json:"description"`
	CreatedAt      time.Time `json:"created_at"`
}

type OutboxEvent struct {
	EventID       string    `json:"event_id"`
	TransactionID string    `json:"transaction_id"`
	Payload       string    `json:"payload"`
	Status        string    `json:"status"` // PENDING, PROCESSED, or DLQ
	RetryCount    int       `json:"retry_count"`
	NextRetryAt   time.Time `json:"next_retry_at"`
	LastError     string    `json:"last_error"`
}
