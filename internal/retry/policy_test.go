package retry

import (
	"errors"
	"testing"
	"time"

	"github.com/viktorpeters/reliable-worker/internal/job"
)

func TestDecide(t *testing.T) {
	p := Policy{Delays: []time.Duration{time.Second, 2 * time.Second, 3 * time.Second}}
	transient := errors.New("timeout")
	cases := []struct {
		name     string
		attempt  int
		err      error
		want     Action
		wantTier int
	}{
		{"success", 1, nil, Ack, -1},
		{"first failure uses tier 0", 1, transient, Retry, 0},
		{"third failure uses tier 2", 3, transient, Retry, 2},
		{"out of attempts", 4, transient, DeadLetter, -1},
		{"permanent goes straight to DLQ", 1, job.Permanent(errors.New("bad input")), DeadLetter, -1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, tier := p.Decide(tc.attempt, tc.err)
			if got != tc.want || tier != tc.wantTier {
				t.Fatalf("Decide(%d, %v) = %v, %d; want %v, %d", tc.attempt, tc.err, got, tier, tc.want, tc.wantTier)
			}
		})
	}
	if p.MaxAttempts() != 4 {
		t.Fatalf("MaxAttempts = %d, want 4", p.MaxAttempts())
	}
}
