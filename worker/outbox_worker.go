// Package worker dispatches transactional outbox events with bounded retries.
package worker

import (
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"ledgercore-go/engine"
	"ledgercore-go/models"
)

var ErrDownstreamUnavailable = errors.New("downstream webhook unavailable")

type Config struct {
	Workers      int
	MaxRetries   int
	BaseBackoff  time.Duration
	PollInterval time.Duration
}

type Pool struct {
	ledger  *engine.LedgerEngine
	cfg     Config
	failure atomic.Bool
	started atomic.Bool
	stop    chan struct{}
	wg      sync.WaitGroup
}

func NewOutboxWorkerPool(ledger *engine.LedgerEngine, cfg Config) *Pool {
	if cfg.Workers < 1 {
		cfg.Workers = 1
	}
	if cfg.MaxRetries < 0 {
		cfg.MaxRetries = 0
	}
	if cfg.BaseBackoff <= 0 {
		cfg.BaseBackoff = 50 * time.Millisecond
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = 10 * time.Millisecond
	}
	return &Pool{ledger: ledger, cfg: cfg, stop: make(chan struct{})}
}

func (p *Pool) SetDownstreamFailure(fail bool) { p.failure.Store(fail) }
func (p *Pool) DownstreamFailure() bool        { return p.failure.Load() }

func (p *Pool) Start() {
	if !p.started.CompareAndSwap(false, true) {
		return
	}
	for i := 0; i < p.cfg.Workers; i++ {
		p.wg.Add(1)
		go p.run()
	}
}

func (p *Pool) Stop() {
	if p.started.Load() {
		close(p.stop)
		p.wg.Wait()
		p.started.Store(false)
	}
}

func (p *Pool) run() {
	defer p.wg.Done()
	ticker := time.NewTicker(p.cfg.PollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-p.stop:
			return
		default:
		}
		if ev, ok := p.ledger.ClaimOutbox(time.Now().UTC()); ok {
			p.dispatch(ev)
			continue
		}
		select {
		case <-p.stop:
			return
		case <-ticker.C:
		}
	}
}

func (p *Pool) dispatch(ev models.OutboxEvent) {
	if !p.failure.Load() {
		p.ledger.FinishOutbox(ev.EventID, "PROCESSED", "", ev.RetryCount, time.Time{})
		return
	}
	retries := ev.RetryCount + 1
	if retries > p.cfg.MaxRetries {
		p.ledger.FinishOutbox(ev.EventID, "DLQ", ErrDownstreamUnavailable.Error(), ev.RetryCount, time.Time{})
		return
	}
	// RetryCount counts failed delivery attempts; max retries means attempts
	// after the initial delivery. Backoff doubles on each retry.
	delay := p.cfg.BaseBackoff * time.Duration(1<<uint(ev.RetryCount))
	p.ledger.FinishOutbox(ev.EventID, "PENDING", ErrDownstreamUnavailable.Error(), retries, time.Now().Add(delay).UTC())
}

func (p *Pool) ReplayDLQ() int { return p.ledger.ReplayDeadLetters() }
