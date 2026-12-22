//go:build integration

// End-to-end against real RabbitMQ and Redis, including a mid-run worker restart.
//
//	AMQP_URL=amqp://guest:guest@localhost:5672/ REDIS_URL=redis://localhost:6379/0 \
//	  go test -tags integration -race -count=1 -v ./test/...
package test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"os"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/redis/go-redis/v9"

	"github.com/viktorpeters/reliable-worker/internal/broker"
	"github.com/viktorpeters/reliable-worker/internal/handlers"
	"github.com/viktorpeters/reliable-worker/internal/idempotency"
	"github.com/viktorpeters/reliable-worker/internal/job"
	"github.com/viktorpeters/reliable-worker/internal/metrics"
	"github.com/viktorpeters/reliable-worker/internal/processor"
	"github.com/viktorpeters/reliable-worker/internal/retry"
)

func getenv(k, d string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return d
}

func TestEveryJobEndsExactlyOnceDespiteFailuresAndARestart(t *testing.T) {
	amqpURL := getenv("AMQP_URL", "amqp://guest:guest@localhost:5672/")
	ropts, err := redis.ParseURL(getenv("REDIS_URL", "redis://localhost:6379/0"))
	if err != nil {
		t.Fatal(err)
	}
	rdb := redis.NewClient(ropts)
	defer rdb.Close()
	ctx := context.Background()
	if err := rdb.FlushDB(ctx).Err(); err != nil {
		t.Fatal(err)
	}

	delays := []time.Duration{100 * time.Millisecond, 200 * time.Millisecond, 400 * time.Millisecond, 800 * time.Millisecond, time.Second}
	conn, err := amqp.Dial(amqpURL)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ch, err := conn.Channel()
	if err != nil {
		t.Fatal(err)
	}
	if err := broker.Declare(ch, delays); err != nil {
		t.Fatal(err)
	}
	for _, q := range []string{broker.WorkQueue, broker.DLQ} {
		if _, err := ch.QueuePurge(q, false); err != nil {
			t.Fatal(err)
		}
	}

	const total, invalid = 400, 10
	pub, err := broker.NewPublisher(conn)
	if err != nil {
		t.Fatal(err)
	}
	for i := range total {
		payload := json.RawMessage(fmt.Sprintf(`{"to":"u%d@example.com"}`, i))
		if i < invalid {
			payload = json.RawMessage(`{}`)
		}
		b, _ := json.Marshal(job.Job{ID: fmt.Sprintf("it-%04d", i), Type: "email.send", Payload: payload})
		if err := pub.Publish(ctx, "work", b, nil, fmt.Sprintf("it-%04d", i)); err != nil {
			t.Fatal(err)
		}
	}

	m := metrics.New()
	start := func() context.CancelFunc {
		log := slog.New(slog.NewTextHandler(io.Discard, nil))
		proc := processor.New(
			map[string]job.Handler{"email.send": handlers.Email{Redis: rdb, FailRate: 0.3}},
			idempotency.NewRedisStore(rdb, "idem"), m, log,
			processor.Options{Policy: retry.Policy{Delays: delays}, HandlerTimeout: 2 * time.Second},
		)
		c := &broker.Consumer{URL: amqpURL, Concurrency: 8, ShutdownTimeout: 5 * time.Second, Delays: delays, Proc: proc, Log: log, Ready: func(bool) {}}
		cctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		go func() { _ = c.Run(cctx); close(done) }()
		return func() { cancel(); <-done }
	}

	// Run, stop gracefully part-way through, start a fresh worker: nothing may be lost or doubled.
	stop := start()
	time.Sleep(700 * time.Millisecond)
	stop()
	stop = start()
	defer stop()

	valid := int64(total - invalid)
	deadline := time.Now().Add(60 * time.Second)
	for time.Now().Before(deadline) {
		applied, _ := rdb.Get(ctx, "effects:applied").Int64()
		q, err := ch.QueueDeclarePassive(broker.DLQ, true, false, false, false, amqp.Table{"x-queue-type": "quorum"})
		if err != nil {
			t.Fatal(err)
		}
		// With a 30% failure rate and 6 attempts, a few valid jobs may legitimately exhaust their retries (0.3^6 ≈ 0.07%).
		if applied+int64(q.Messages) == int64(total) {
			if int64(q.Messages) < invalid {
				t.Fatalf("DLQ has %d messages, expected at least the %d invalid jobs", q.Messages, invalid)
			}
			t.Logf("applied=%d dead_lettered=%d retries=%d duplicates=%d", applied, q.Messages, m.Count("retry"), m.Count("duplicate"))
			if applied > valid {
				t.Fatalf("effects applied %d times for %d valid jobs: duplicate side effects", applied, valid)
			}
			return
		}
		time.Sleep(200 * time.Millisecond)
	}
	applied, _ := rdb.Get(ctx, "effects:applied").Int64()
	t.Fatalf("timed out: applied=%d of %d valid jobs", applied, valid)
}
