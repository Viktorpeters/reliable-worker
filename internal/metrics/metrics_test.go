package metrics

import (
	"strings"
	"testing"
	"time"
)

func TestExposition(t *testing.T) {
	m := New()
	m.Outcome("ack")
	m.Outcome("ack")
	m.Outcome("retry")
	m.Observe(30 * time.Millisecond)
	var b strings.Builder
	_, _ = m.WriteTo(&b)
	out := b.String()
	for _, want := range []string{
		`worker_jobs_total{outcome="ack"} 2`,
		`worker_jobs_total{outcome="retry"} 1`,
		`worker_handler_duration_seconds_bucket{le="0.05"} 1`,
		`worker_handler_duration_seconds_bucket{le="0.025"} 0`,
		`worker_handler_duration_seconds_count 1`,
		`worker_in_flight 0`,
	} {
		if !strings.Contains(out, want) {
			t.Errorf("missing %q in:\n%s", want, out)
		}
	}
}
