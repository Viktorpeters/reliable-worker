// Package processor holds the decision logic for one delivery, independent of RabbitMQ,
// so every path (success, retry, dead letter, duplicate, timeout) is unit-testable.
package processor

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"github.com/viktorpeters/reliable-worker/internal/idempotency"
	"github.com/viktorpeters/reliable-worker/internal/job"
	"github.com/viktorpeters/reliable-worker/internal/metrics"
	"github.com/viktorpeters/reliable-worker/internal/retry"
)

// Decision tells the broker layer what to do with the delivery.
type Decision struct {
	Action retry.Action
	// Tier is the delay queue to use for a Retry.
	Tier int
	// NextAttempt is the attempt number the retried message carries.
	NextAttempt int
	// Reason is recorded on dead-lettered messages for whoever investigates.
	Reason string
	// Outcome is the metric label.
	Outcome string
	JobID   string
}

type Options struct {
	Policy         retry.Policy
	HandlerTimeout time.Duration
	Lease          time.Duration // how long one attempt may hold a job
	Keep           time.Duration // how long finished IDs are remembered
}

type Processor struct {
	handlers map[string]job.Handler
	store    idempotency.Store
	metrics  *metrics.Registry
	log      *slog.Logger
	opts     Options
}

func New(handlers map[string]job.Handler, store idempotency.Store, m *metrics.Registry, log *slog.Logger, opts Options) *Processor {
	if opts.HandlerTimeout <= 0 {
		opts.HandlerTimeout = 30 * time.Second
	}
	if opts.Lease <= opts.HandlerTimeout {
		opts.Lease = opts.HandlerTimeout + 10*time.Second
	}
	if opts.Keep <= 0 {
		opts.Keep = 7 * 24 * time.Hour
	}
	return &Processor{handlers: handlers, store: store, metrics: m, log: log, opts: opts}
}

// Process runs one attempt of one delivery. attempt is 1-based.
func (p *Processor) Process(ctx context.Context, body []byte, attempt int) Decision {
	d := p.process(ctx, body, attempt)
	p.metrics.Outcome(d.Outcome)
	return d
}

func (p *Processor) process(ctx context.Context, body []byte, attempt int) Decision {
	var j job.Job
	if err := json.Unmarshal(body, &j); err != nil {
		return Decision{Action: retry.DeadLetter, Reason: "malformed json: " + err.Error(), Outcome: "dead_letter"}
	}
	if err := j.Validate(); err != nil {
		return Decision{Action: retry.DeadLetter, Reason: err.Error(), Outcome: "dead_letter", JobID: j.ID}
	}
	log := p.log.With("job_id", j.ID, "type", j.Type, "attempt", attempt)

	state, err := p.store.Begin(ctx, j.ID, p.opts.Lease)
	switch {
	case err != nil:
		// Without the store we cannot rule out a duplicate, so don't run the work blind.
		log.Warn("idempotency store unavailable; deferring", "err", err)
		return Decision{Action: retry.Retry, Tier: 0, NextAttempt: attempt, Outcome: "deferred", JobID: j.ID}
	case state == idempotency.Done:
		log.Info("duplicate delivery of a finished job; acknowledging")
		return Decision{Action: retry.Ack, Outcome: "duplicate", JobID: j.ID}
	case state == idempotency.InProgress:
		return Decision{Action: retry.Retry, Tier: 0, NextAttempt: attempt, Outcome: "deferred", JobID: j.ID}
	}

	h, ok := p.handlers[j.Type]
	var herr error
	if !ok {
		herr = job.Permanent(fmt.Errorf("no handler for type %q", j.Type))
	} else {
		herr = p.run(ctx, h, j)
	}

	action, tier := p.opts.Policy.Decide(attempt, herr)
	switch action {
	case retry.Ack:
		if err := p.store.Complete(ctx, j.ID, p.opts.Keep); err != nil {
			log.Error("could not mark job done", "err", err)
		}
		return Decision{Action: retry.Ack, Outcome: "ack", JobID: j.ID}
	case retry.Retry:
		_ = p.store.Release(ctx, j.ID)
		log.Warn("attempt failed; scheduling retry", "err", herr, "delay", p.opts.Policy.Delays[tier])
		return Decision{Action: retry.Retry, Tier: tier, NextAttempt: attempt + 1, Outcome: "retry", JobID: j.ID}
	default:
		// Released, not completed: someone may fix the cause and replay it from the DLQ.
		_ = p.store.Release(ctx, j.ID)
		log.Error("job dead-lettered", "err", herr)
		return Decision{Action: retry.DeadLetter, Reason: herr.Error(), Outcome: "dead_letter", JobID: j.ID}
	}
}

func (p *Processor) run(ctx context.Context, h job.Handler, j job.Job) (err error) {
	ctx, cancel := context.WithTimeout(ctx, p.opts.HandlerTimeout)
	defer cancel()
	p.metrics.InFlight.Add(1)
	start := time.Now()
	defer func() {
		p.metrics.InFlight.Add(-1)
		p.metrics.Observe(time.Since(start))
		if r := recover(); r != nil {
			err = fmt.Errorf("handler panicked: %v", r)
		}
	}()
	return h.Handle(ctx, j)
}
