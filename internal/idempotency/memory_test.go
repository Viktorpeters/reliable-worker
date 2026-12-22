package idempotency

import (
	"context"
	"testing"
	"time"
)

func TestMemoryStoreLifecycle(t *testing.T) {
	ctx := context.Background()
	s := NewMemoryStore()
	now := time.Unix(0, 0)
	s.now = func() time.Time { return now }

	if st, _ := s.Begin(ctx, "a", time.Minute); st != Acquired {
		t.Fatalf("first Begin = %v, want Acquired", st)
	}
	if st, _ := s.Begin(ctx, "a", time.Minute); st != InProgress {
		t.Fatalf("second Begin = %v, want InProgress", st)
	}
	now = now.Add(2 * time.Minute) // the first worker crashed; its lease expires
	if st, _ := s.Begin(ctx, "a", time.Minute); st != Acquired {
		t.Fatalf("Begin after lease expiry = %v, want Acquired", st)
	}
	_ = s.Complete(ctx, "a", time.Hour)
	if st, _ := s.Begin(ctx, "a", time.Minute); st != Done {
		t.Fatalf("Begin after Complete = %v, want Done", st)
	}
	_ = s.Release(ctx, "b")
	if st, _ := s.Begin(ctx, "b", time.Minute); st != Acquired {
		t.Fatalf("Begin on fresh id = %v, want Acquired", st)
	}
}
