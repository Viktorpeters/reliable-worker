// Package metrics exposes Prometheus metrics without pulling in a client library.
package metrics

import (
	"fmt"
	"io"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// Registry holds the worker's metrics.
type Registry struct {
	mu       sync.Mutex
	outcomes map[string]*atomic.Int64 // jobs_total{outcome=...}
	InFlight atomic.Int64
	buckets  []float64
	counts   []atomic.Int64
	sum      atomic.Int64 // microseconds
	total    atomic.Int64
}

func New() *Registry {
	b := []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10}
	return &Registry{outcomes: map[string]*atomic.Int64{}, buckets: b, counts: make([]atomic.Int64, len(b))}
}

// Outcome counts one finished attempt: ack, retry, dead_letter, duplicate, deferred.
func (r *Registry) Outcome(name string) {
	r.mu.Lock()
	c, ok := r.outcomes[name]
	if !ok {
		c = &atomic.Int64{}
		r.outcomes[name] = c
	}
	r.mu.Unlock()
	c.Add(1)
}

// Count returns the current value of an outcome counter.
func (r *Registry) Count(name string) int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	if c, ok := r.outcomes[name]; ok {
		return c.Load()
	}
	return 0
}

// Observe records how long one handler call took.
func (r *Registry) Observe(d time.Duration) {
	s := d.Seconds()
	for i, b := range r.buckets {
		if s <= b {
			r.counts[i].Add(1)
		}
	}
	r.sum.Add(d.Microseconds())
	r.total.Add(1)
}

// WriteTo writes the Prometheus text exposition format.
func (r *Registry) WriteTo(w io.Writer) (int64, error) {
	var n int64
	p := func(format string, a ...any) {
		k, _ := fmt.Fprintf(w, format, a...)
		n += int64(k)
	}
	p("# HELP worker_jobs_total Finished attempts by outcome.\n# TYPE worker_jobs_total counter\n")
	r.mu.Lock()
	names := make([]string, 0, len(r.outcomes))
	for k := range r.outcomes {
		names = append(names, k)
	}
	r.mu.Unlock()
	sort.Strings(names)
	for _, k := range names {
		p("worker_jobs_total{outcome=%q} %d\n", k, r.Count(k))
	}
	p("# HELP worker_in_flight Jobs being processed right now.\n# TYPE worker_in_flight gauge\nworker_in_flight %d\n", r.InFlight.Load())
	p("# HELP worker_handler_duration_seconds Handler duration.\n# TYPE worker_handler_duration_seconds histogram\n")
	for i, b := range r.buckets {
		p("worker_handler_duration_seconds_bucket{le=\"%g\"} %d\n", b, r.counts[i].Load())
	}
	p("worker_handler_duration_seconds_bucket{le=\"+Inf\"} %d\n", r.total.Load())
	p("worker_handler_duration_seconds_sum %g\n", float64(r.sum.Load())/1e6)
	p("worker_handler_duration_seconds_count %d\n", r.total.Load())
	return n, nil
}
