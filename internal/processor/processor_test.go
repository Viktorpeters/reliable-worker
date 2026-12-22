package processor

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/viktorpeters/reliable-worker/internal/idempotency"
	"github.com/viktorpeters/reliable-worker/internal/job"
	"github.com/viktorpeters/reliable-worker/internal/metrics"
	"github.com/viktorpeters/reliable-worker/internal/retry"
)

func body(t *testing.T, id, typ string) []byte {
	t.Helper()
	b, err := json.Marshal(job.Job{ID: id, Type: typ, Payload: json.RawMessage(`{}`)})
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func newProc(h job.Handler, store idempotency.Store) (*Processor, *metrics.Registry) {
	m := metrics.New()
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	p := New(map[string]job.Handler{"t": h}, store, m, log, Options{
		Policy:         retry.Policy{Delays: []time.Duration{time.Second, time.Second}},
		HandlerTimeout: 200 * time.Millisecond,
	})
	return p, m
}

var ok = job.HandlerFunc(func(context.Context, job.Job) error { return nil })

func TestSuccessAcksAndMarksDone(t *testing.T) {
	store := idempotency.NewMemoryStore()
	p, m := newProc(ok, store)
	if d := p.Process(context.Background(), body(t, "1", "t"), 1); d.Action != retry.Ack {
		t.Fatalf("got %v, want ack", d.Action)
	}
	if st, _ := store.Begin(context.Background(), "1", time.Minute); st != idempotency.Done {
		t.Fatalf("job not marked done")
	}
	if m.Count("ack") != 1 {
		t.Fatalf("ack metric = %d", m.Count("ack"))
	}
}

func TestDuplicateDeliveryRunsOnce(t *testing.T) {
	var calls atomic.Int32
	h := job.HandlerFunc(func(context.Context, job.Job) error { calls.Add(1); return nil })
	p, m := newProc(h, idempotency.NewMemoryStore())
	for range 3 {
		if d := p.Process(context.Background(), body(t, "dup", "t"), 1); d.Action != retry.Ack {
			t.Fatalf("got %v, want ack", d.Action)
		}
	}
	if calls.Load() != 1 {
		t.Fatalf("handler ran %d times, want 1", calls.Load())
	}
	if m.Count("duplicate") != 2 {
		t.Fatalf("duplicate metric = %d, want 2", m.Count("duplicate"))
	}
}

func TestConcurrentDuplicatesRunOnce(t *testing.T) {
	var calls atomic.Int32
	h := job.HandlerFunc(func(context.Context, job.Job) error { calls.Add(1); time.Sleep(20 * time.Millisecond); return nil })
	p, _ := newProc(h, idempotency.NewMemoryStore())
	var wg sync.WaitGroup
	for range 20 {
		wg.Add(1)
		go func() { defer wg.Done(); p.Process(context.Background(), body(t, "race", "t"), 1) }()
	}
	wg.Wait()
	if calls.Load() != 1 {
		t.Fatalf("handler ran %d times under concurrent delivery, want 1", calls.Load())
	}
}

func TestTransientFailureRetriesThenDeadLetters(t *testing.T) {
	h := job.HandlerFunc(func(context.Context, job.Job) error { return errors.New("smtp timeout") })
	p, _ := newProc(h, idempotency.NewMemoryStore())
	ctx := context.Background()
	d1 := p.Process(ctx, body(t, "f", "t"), 1)
	d2 := p.Process(ctx, body(t, "f", "t"), 2)
	d3 := p.Process(ctx, body(t, "f", "t"), 3)
	if d1.Action != retry.Retry || d1.Tier != 0 || d1.NextAttempt != 2 {
		t.Fatalf("attempt 1: %+v", d1)
	}
	if d2.Action != retry.Retry || d2.Tier != 1 || d2.NextAttempt != 3 {
		t.Fatalf("attempt 2: %+v", d2)
	}
	if d3.Action != retry.DeadLetter || !strings.Contains(d3.Reason, "smtp timeout") {
		t.Fatalf("attempt 3: %+v", d3)
	}
}

func TestPermanentAndInvalidGoStraightToDLQ(t *testing.T) {
	h := job.HandlerFunc(func(context.Context, job.Job) error { return job.Permanent(errors.New("no recipient")) })
	p, _ := newProc(h, idempotency.NewMemoryStore())
	ctx := context.Background()
	for name, b := range map[string][]byte{
		"permanent":    body(t, "p", "t"),
		"unknown type": body(t, "u", "nope"),
		"no id":        body(t, "", "t"),
		"not json":     []byte("{oops"),
	} {
		if d := p.Process(ctx, b, 1); d.Action != retry.DeadLetter {
			t.Errorf("%s: got %v, want dead_letter", name, d.Action)
		}
	}
}

func TestTimeoutAndPanicAreTransient(t *testing.T) {
	slow := job.HandlerFunc(func(ctx context.Context, _ job.Job) error { <-ctx.Done(); return ctx.Err() })
	p, _ := newProc(slow, idempotency.NewMemoryStore())
	if d := p.Process(context.Background(), body(t, "slow", "t"), 1); d.Action != retry.Retry {
		t.Fatalf("timeout: got %v, want retry", d.Action)
	}
	boom := job.HandlerFunc(func(context.Context, job.Job) error { panic("nil map") })
	p2, _ := newProc(boom, idempotency.NewMemoryStore())
	if d := p2.Process(context.Background(), body(t, "boom", "t"), 1); d.Action != retry.Retry || !strings.Contains(d.Reason+d.Outcome, "retry") {
		t.Fatalf("panic: got %+v, want retry", d)
	}
}

type brokenStore struct{}

func (brokenStore) Begin(context.Context, string, time.Duration) (idempotency.State, error) {
	return 0, errors.New("redis down")
}
func (brokenStore) Complete(context.Context, string, time.Duration) error { return nil }
func (brokenStore) Release(context.Context, string) error                 { return nil }

func TestStoreOutageDefersWithoutRunningOrBurningAnAttempt(t *testing.T) {
	var calls atomic.Int32
	h := job.HandlerFunc(func(context.Context, job.Job) error { calls.Add(1); return nil })
	p, _ := newProc(h, brokenStore{})
	d := p.Process(context.Background(), body(t, "x", "t"), 2)
	if d.Action != retry.Retry || d.NextAttempt != 2 || calls.Load() != 0 {
		t.Fatalf("got %+v, calls=%d", d, calls.Load())
	}
}
