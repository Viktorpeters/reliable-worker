// Package idempotency makes at-least-once delivery behave like exactly-once processing.
//
// RabbitMQ (like every broker) may deliver a message more than once: a worker can
// finish the work and crash before its ack arrives. The store remembers which job
// IDs are finished, and briefly leases IDs that are in progress, so a duplicate is
// recognised and acknowledged without running the work again.
package idempotency

import (
	"context"
	"sync"
	"time"
)

// State is what Begin found.
type State int

const (
	Acquired   State = iota // nobody has this job: you own it now
	InProgress              // another worker holds a live lease: back off
	Done                    // already finished: just ack the duplicate
)

// Store is implemented by RedisStore (production) and MemoryStore (tests, single process).
type Store interface {
	// Begin claims id for lease. A lease that is not completed in time expires, so a crashed worker never blocks a job forever.
	Begin(ctx context.Context, id string, lease time.Duration) (State, error)
	// Complete marks id finished for keep.
	Complete(ctx context.Context, id string, keep time.Duration) error
	// Release drops the lease so a retry can claim it.
	Release(ctx context.Context, id string) error
}

// MemoryStore keeps state in process memory.
type MemoryStore struct {
	mu     sync.Mutex
	leases map[string]time.Time
	done   map[string]time.Time
	now    func() time.Time
}

func NewMemoryStore() *MemoryStore {
	return &MemoryStore{leases: map[string]time.Time{}, done: map[string]time.Time{}, now: time.Now}
}

func (m *MemoryStore) Begin(_ context.Context, id string, lease time.Duration) (State, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := m.now()
	if exp, ok := m.done[id]; ok && now.Before(exp) {
		return Done, nil
	}
	if exp, ok := m.leases[id]; ok && now.Before(exp) {
		return InProgress, nil
	}
	m.leases[id] = now.Add(lease)
	return Acquired, nil
}

func (m *MemoryStore) Complete(_ context.Context, id string, keep time.Duration) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.leases, id)
	m.done[id] = m.now().Add(keep)
	return nil
}

func (m *MemoryStore) Release(_ context.Context, id string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.leases, id)
	return nil
}
