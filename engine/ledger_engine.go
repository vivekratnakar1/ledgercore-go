// Package engine implements a concurrent, in-memory double-entry ledger.
package engine

import (
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"ledgercore-go/models"
)

var (
	ErrInvalidTransfer   = errors.New("invalid transfer")
	ErrAccountNotFound   = errors.New("account not found")
	ErrInsufficientFunds = errors.New("insufficient funds")
	ErrCurrencyMismatch  = errors.New("account currencies do not match")
)

const (
	Debit     = "DEBIT"
	Credit    = "CREDIT"
	Completed = "COMPLETED"
	Failed    = "FAILED"
)

type accountState struct {
	account models.Account
	mu      sync.Mutex
}

type idempotencyRecord struct {
	done        chan struct{}
	transaction models.Transaction
	state       string
}

type LedgerEngine struct {
	mu           sync.RWMutex // protects maps, ledger, transactions and outbox
	accounts     map[string]*accountState
	entries      []models.LedgerEntry
	transactions map[string]models.Transaction
	idempotency  map[string]*idempotencyRecord
	outbox       []models.OutboxEvent
	treasuryID   string
	sequence     atomic.Uint64
}

// NewLedgerEngine creates an engine. treasuryAccountID may be empty; when set,
// that account is permitted to have a negative derived balance (mint account).
func NewLedgerEngine(treasuryAccountID string) *LedgerEngine {
	return &LedgerEngine{accounts: make(map[string]*accountState), transactions: make(map[string]models.Transaction), idempotency: make(map[string]*idempotencyRecord), treasuryID: treasuryAccountID}
}

func (e *LedgerEngine) id(prefix string) string {
	return fmt.Sprintf("%s-%d", prefix, e.sequence.Add(1))
}

func (e *LedgerEngine) CreateAccount(a models.Account) error {
	if a.ID == "" || a.Currency == "" {
		return fmt.Errorf("account ID and currency are required")
	}
	if a.CreatedAt.IsZero() {
		a.CreatedAt = time.Now().UTC()
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if _, exists := e.accounts[a.ID]; exists {
		return fmt.Errorf("account %q already exists", a.ID)
	}
	e.accounts[a.ID] = &accountState{account: a}
	return nil
}

func (e *LedgerEngine) account(id string) (*accountState, error) {
	e.mu.RLock()
	a := e.accounts[id]
	e.mu.RUnlock()
	if a == nil {
		return nil, fmt.Errorf("%w: %s", ErrAccountNotFound, id)
	}
	return a, nil
}

// Transfer performs an atomic double-entry transfer. A duplicate key waits for
// the first request and receives its exact transaction result.
func (e *LedgerEngine) Transfer(key, fromID, toID string, amount int64, description string) models.Transaction {
	if key == "" {
		return e.failed(key, fromID, toID, amount, description, ErrInvalidTransfer.Error())
	}
	e.mu.Lock()
	if existing := e.idempotency[key]; existing != nil {
		e.mu.Unlock()
		<-existing.done
		return existing.transaction
	}
	record := &idempotencyRecord{done: make(chan struct{}), state: "IN_FLIGHT"}
	e.idempotency[key] = record
	e.mu.Unlock()

	tx := e.executeTransfer(key, fromID, toID, amount, description)
	e.mu.Lock()
	record.transaction = tx
	record.state = "COMPLETED"
	e.transactions[tx.ID] = tx
	close(record.done)
	e.mu.Unlock()
	return tx
}

func (e *LedgerEngine) failed(key, fromID, toID string, amount int64, description, reason string) models.Transaction {
	return models.Transaction{ID: e.id("txn"), IdempotencyKey: key, FromAccountID: fromID, ToAccountID: toID, AmountPaise: amount, Status: Failed, Description: reason + ": " + description, CreatedAt: time.Now().UTC()}
}

func (e *LedgerEngine) executeTransfer(key, fromID, toID string, amount int64, description string) models.Transaction {
	if amount <= 0 || fromID == toID {
		return e.failed(key, fromID, toID, amount, description, ErrInvalidTransfer.Error())
	}
	from, err := e.account(fromID)
	if err != nil {
		return e.failed(key, fromID, toID, amount, description, err.Error())
	}
	to, err := e.account(toID)
	if err != nil {
		return e.failed(key, fromID, toID, amount, description, err.Error())
	}
	// Deterministic lexical lock ordering prevents A->B / B->A deadlocks.
	locks := []struct {
		id string
		a  *accountState
	}{{fromID, from}, {toID, to}}
	sort.Slice(locks, func(i, j int) bool { return locks[i].id < locks[j].id })
	locks[0].a.mu.Lock()
	locks[1].a.mu.Lock()
	defer locks[1].a.mu.Unlock()
	defer locks[0].a.mu.Unlock()

	e.mu.Lock()
	defer e.mu.Unlock()
	if from.account.Currency != to.account.Currency {
		return e.failed(key, fromID, toID, amount, description, ErrCurrencyMismatch.Error())
	}
	balance := e.balanceLocked(fromID)
	if fromID != e.treasuryID && balance < amount {
		return e.failed(key, fromID, toID, amount, description, ErrInsufficientFunds.Error())
	}
	now := time.Now().UTC()
	tx := models.Transaction{ID: e.id("txn"), IdempotencyKey: key, FromAccountID: fromID, ToAccountID: toID, AmountPaise: amount, Status: Completed, Description: description, CreatedAt: now}
	e.entries = append(e.entries,
		models.LedgerEntry{EntryID: e.id("entry"), TransactionID: tx.ID, AccountID: fromID, Type: Debit, AmountPaise: amount, CreatedAt: now},
		models.LedgerEntry{EntryID: e.id("entry"), TransactionID: tx.ID, AccountID: toID, Type: Credit, AmountPaise: amount, CreatedAt: now},
	)
	payload, _ := json.Marshal(tx)
	e.outbox = append(e.outbox, models.OutboxEvent{EventID: e.id("event"), TransactionID: tx.ID, Payload: string(payload), Status: "PENDING", NextRetryAt: now})
	return tx
}

func (e *LedgerEngine) balanceLocked(accountID string) int64 {
	var balance int64
	for _, entry := range e.entries {
		if entry.AccountID == accountID {
			if entry.Type == Credit {
				balance += entry.AmountPaise
			} else if entry.Type == Debit {
				balance -= entry.AmountPaise
			}
		}
	}
	return balance
}

// Balance derives the value exclusively from immutable ledger entries.
func (e *LedgerEngine) Balance(accountID string) (int64, error) {
	a, err := e.account(accountID)
	if err != nil {
		return 0, err
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.balanceLocked(accountID), nil
}

func (e *LedgerEngine) Entries() []models.LedgerEntry {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return append([]models.LedgerEntry(nil), e.entries...)
}
func (e *LedgerEngine) Transactions() []models.Transaction {
	e.mu.RLock()
	defer e.mu.RUnlock()
	out := make([]models.Transaction, 0, len(e.transactions))
	for _, tx := range e.transactions {
		out = append(out, tx)
	}
	return out
}
func (e *LedgerEngine) OutboxEvents() []models.OutboxEvent {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return append([]models.OutboxEvent(nil), e.outbox...)
}

// AuditInvariantCheck verifies global debit/credit equality and non-negative
// customer balances from the ledger snapshot.
func (e *LedgerEngine) AuditInvariantCheck() error {
	e.mu.RLock()
	defer e.mu.RUnlock()
	var debits, credits int64
	balances := make(map[string]int64, len(e.accounts))
	for _, entry := range e.entries {
		if entry.AmountPaise <= 0 {
			return fmt.Errorf("invalid ledger amount in entry %s", entry.EntryID)
		}
		switch entry.Type {
		case Debit:
			debits += entry.AmountPaise
			balances[entry.AccountID] -= entry.AmountPaise
		case Credit:
			credits += entry.AmountPaise
			balances[entry.AccountID] += entry.AmountPaise
		default:
			return fmt.Errorf("invalid entry type %q", entry.Type)
		}
	}
	if debits != credits {
		return fmt.Errorf("ledger imbalance: credits=%d debits=%d", credits, debits)
	}
	for id, balance := range balances {
		if id != e.treasuryID && balance < 0 {
			return fmt.Errorf("negative customer balance for %s: %d", id, balance)
		}
	}
	return nil
}
