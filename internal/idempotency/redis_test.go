package idempotency

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

// Runs when REDIS_URL is set (CI starts Redis as a service container).
func TestRedisStore(t *testing.T) {
	url := os.Getenv("REDIS_URL")
	if url == "" {
		t.Skip("REDIS_URL not set")
	}
	opts, err := redis.ParseURL(url)
	if err != nil {
		t.Fatal(err)
	}
	rdb := redis.NewClient(opts)
	defer rdb.Close()
	ctx := context.Background()
	s := NewRedisStore(rdb, "test-idem-"+time.Now().Format("150405.000"))

	if st, err := s.Begin(ctx, "a", time.Second); err != nil || st != Acquired {
		t.Fatalf("Begin = %v, %v", st, err)
	}
	if st, _ := s.Begin(ctx, "a", time.Second); st != InProgress {
		t.Fatalf("second Begin = %v, want InProgress", st)
	}
	if err := s.Complete(ctx, "a", time.Minute); err != nil {
		t.Fatal(err)
	}
	if st, _ := s.Begin(ctx, "a", time.Second); st != Done {
		t.Fatalf("after Complete = %v, want Done", st)
	}
	if st, _ := s.Begin(ctx, "lease", 50*time.Millisecond); st != Acquired {
		t.Fatal("lease not acquired")
	}
	time.Sleep(80 * time.Millisecond)
	if st, _ := s.Begin(ctx, "lease", time.Second); st != Acquired {
		t.Fatalf("expired lease = %v, want Acquired", st)
	}
}
