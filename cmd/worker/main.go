// Command worker consumes jobs from RabbitMQ with retries, a dead-letter queue,
// idempotent processing, graceful shutdown and Prometheus metrics.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/viktorpeters/reliable-worker/internal/broker"
	"github.com/viktorpeters/reliable-worker/internal/config"
	"github.com/viktorpeters/reliable-worker/internal/handlers"
	"github.com/viktorpeters/reliable-worker/internal/idempotency"
	"github.com/viktorpeters/reliable-worker/internal/job"
	"github.com/viktorpeters/reliable-worker/internal/metrics"
	"github.com/viktorpeters/reliable-worker/internal/processor"
	"github.com/viktorpeters/reliable-worker/internal/retry"
	"github.com/viktorpeters/reliable-worker/internal/server"
)

// version is set at build time: -ldflags "-X main.version=v1.2.3".
var version = "dev"

func main() {
	cfg, err := config.Load()
	if err != nil {
		slog.Error("bad configuration", "err", err)
		os.Exit(2)
	}
	level := slog.LevelInfo
	_ = level.UnmarshalText([]byte(cfg.LogLevel))
	log := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: level}))

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	ropts, err := redis.ParseURL(cfg.RedisURL)
	if err != nil {
		log.Error("bad REDIS_URL", "err", err)
		os.Exit(2)
	}
	rdb := redis.NewClient(ropts)
	defer rdb.Close()

	m := metrics.New()
	var ready atomic.Bool
	proc := processor.New(
		map[string]job.Handler{"email.send": handlers.Email{Redis: rdb, FailRate: cfg.FailRate}},
		idempotency.NewRedisStore(rdb, "idem"),
		m, log,
		processor.Options{Policy: retry.Policy{Delays: cfg.RetryDelays}, HandlerTimeout: cfg.HandlerTimeout},
	)

	srv := server.New(cfg.HTTPAddr, m, &ready)
	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("http server", "err", err)
		}
	}()

	consumer := &broker.Consumer{
		URL: cfg.AMQPURL, Concurrency: cfg.Concurrency, ShutdownTimeout: cfg.ShutdownTimeout,
		Delays: cfg.RetryDelays, Proc: proc, Log: log, Ready: ready.Store,
	}
	log.Info("worker starting", "version", version, "concurrency", cfg.Concurrency, "retry_delays", fmt.Sprint(cfg.RetryDelays))
	_ = consumer.Run(ctx)

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdownCtx)
	log.Info("worker stopped")
}
