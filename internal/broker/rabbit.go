// Package broker connects the processor to RabbitMQ.
//
// Topology (all declared idempotently at startup):
//
//	exchange  jobs (direct)
//	queue     jobs.work        <- key "work"     consumed by workers
//	queue     jobs.retry.N     <- key "retry.N"  TTL = delay N, dead-letters back to "work"
//	queue     jobs.dlq         <- key "dead"     parked for humans
//
// Retries and dead letters are published with publisher confirms BEFORE the original
// is acked. A crash in between can only cause a duplicate, never a loss, and the
// idempotency store absorbs duplicates.
package broker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/viktorpeters/reliable-worker/internal/processor"
	"github.com/viktorpeters/reliable-worker/internal/retry"
)

const (
	Exchange  = "jobs"
	WorkQueue = "jobs.work"
	DLQ       = "jobs.dlq"
	attemptH  = "x-attempt"
)

func RetryQueue(i int) string { return fmt.Sprintf("jobs.retry.%d", i) }

// Declare creates the exchange and queues. Safe to call on every start.
func Declare(ch *amqp.Channel, delays []time.Duration) error {
	if err := ch.ExchangeDeclare(Exchange, "direct", true, false, false, false, nil); err != nil {
		return err
	}
	bind := func(q, key string, args amqp.Table) error {
		if _, err := ch.QueueDeclare(q, true, false, false, false, args); err != nil {
			return err
		}
		return ch.QueueBind(q, key, Exchange, false, nil)
	}
	if err := bind(WorkQueue, "work", amqp.Table{"x-queue-type": "quorum"}); err != nil {
		return err
	}
	for i, d := range delays {
		args := amqp.Table{"x-message-ttl": d.Milliseconds(), "x-dead-letter-exchange": Exchange, "x-dead-letter-routing-key": "work"}
		if err := bind(RetryQueue(i), fmt.Sprintf("retry.%d", i), args); err != nil {
			return err
		}
	}
	return bind(DLQ, "dead", amqp.Table{"x-queue-type": "quorum"})
}

// Publisher sends messages with publisher confirms: Publish returns only after the broker has the message safely.
type Publisher struct {
	mu sync.Mutex
	ch *amqp.Channel
}

func NewPublisher(conn *amqp.Connection) (*Publisher, error) {
	ch, err := conn.Channel()
	if err != nil {
		return nil, err
	}
	if err := ch.Confirm(false); err != nil {
		return nil, err
	}
	return &Publisher{ch: ch}, nil
}

func (p *Publisher) Publish(ctx context.Context, key string, body []byte, headers amqp.Table, messageID string) error {
	p.mu.Lock()
	conf, err := p.ch.PublishWithDeferredConfirmWithContext(ctx, Exchange, key, true, false, amqp.Publishing{
		ContentType:  "application/json",
		DeliveryMode: amqp.Persistent,
		MessageId:    messageID,
		Timestamp:    time.Now(),
		Headers:      headers,
		Body:         body,
	})
	p.mu.Unlock()
	if err != nil {
		return err
	}
	ok, err := conf.WaitContext(ctx)
	if err != nil {
		return err
	}
	if !ok {
		return errors.New("broker nacked the publish")
	}
	return nil
}

func (p *Publisher) Close() error { return p.ch.Close() }

// Consumer runs the processor over the work queue with bounded concurrency.
type Consumer struct {
	URL             string
	Concurrency     int
	ShutdownTimeout time.Duration
	Delays          []time.Duration
	Proc            *processor.Processor
	Log             *slog.Logger
	Ready           func(bool)
}

// Run connects, consumes and reconnects with jittered backoff until ctx is cancelled.
// On cancel it stops taking new messages and waits for in-flight ones to finish.
func (c *Consumer) Run(ctx context.Context) error {
	backoff := time.Second
	for {
		err := c.session(ctx)
		c.Ready(false)
		if ctx.Err() != nil {
			return nil
		}
		wait := time.Duration(rand.Int64N(int64(backoff)))
		c.Log.Error("broker session ended; reconnecting", "err", err, "in", wait.Round(time.Millisecond))
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(wait):
		}
		backoff = min(backoff*2, 30*time.Second)
	}
}

func (c *Consumer) session(ctx context.Context) error {
	conn, err := amqp.DialConfig(c.URL, amqp.Config{Heartbeat: 10 * time.Second, Properties: amqp.Table{"connection_name": "reliable-worker"}})
	if err != nil {
		return err
	}
	defer conn.Close()

	ch, err := conn.Channel()
	if err != nil {
		return err
	}
	if err := Declare(ch, c.Delays); err != nil {
		return fmt.Errorf("declare topology: %w", err)
	}
	// Prefetch = concurrency: the broker never pushes more than we can work on, so a slow worker doesn't hoard messages.
	if err := ch.Qos(c.Concurrency, 0, false); err != nil {
		return err
	}
	pub, err := NewPublisher(conn)
	if err != nil {
		return err
	}
	defer pub.Close()

	const tag = "reliable-worker"
	deliveries, err := ch.Consume(WorkQueue, tag, false, false, false, false, nil)
	if err != nil {
		return err
	}
	closed := conn.NotifyClose(make(chan *amqp.Error, 1))
	c.Ready(true)
	c.Log.Info("consuming", "queue", WorkQueue, "concurrency", c.Concurrency)

	// In-flight work gets its own context: shutdown must not abort a job halfway.
	workCtx, cancelWork := context.WithCancel(context.Background())
	defer cancelWork()
	var wg sync.WaitGroup
	for range c.Concurrency {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for d := range deliveries {
				c.handle(workCtx, pub, d)
			}
		}()
	}

	select {
	case <-ctx.Done():
		c.Log.Info("shutdown: no longer accepting messages; draining in-flight work")
		_ = ch.Cancel(tag, false) // closes `deliveries` once the broker confirms
		done := make(chan struct{})
		go func() { wg.Wait(); close(done) }()
		select {
		case <-done:
			c.Log.Info("shutdown: drained cleanly")
		case <-time.After(c.ShutdownTimeout):
			c.Log.Warn("shutdown: timeout; unacked messages will be redelivered to another worker")
			cancelWork()
		}
		return nil
	case err := <-closed:
		cancelWork()
		wg.Wait()
		return fmt.Errorf("connection closed: %v", err)
	}
}

func (c *Consumer) handle(ctx context.Context, pub *Publisher, d amqp.Delivery) {
	attempt := 1
	if v, ok := d.Headers[attemptH]; ok {
		switch n := v.(type) {
		case int32:
			attempt = int(n)
		case int64:
			attempt = int(n)
		}
	}
	dec := c.Proc.Process(ctx, d.Body, attempt)

	pctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	switch dec.Action {
	case retry.Ack:
		_ = d.Ack(false)
	case retry.Retry:
		h := amqp.Table{attemptH: int32(dec.NextAttempt)}
		if err := pub.Publish(pctx, fmt.Sprintf("retry.%d", dec.Tier), d.Body, h, d.MessageId); err != nil {
			c.Log.Error("could not schedule retry; requeueing", "err", err)
			_ = d.Nack(false, true)
			return
		}
		_ = d.Ack(false)
	case retry.DeadLetter:
		h := amqp.Table{attemptH: int32(attempt), "x-error": dec.Reason, "x-dead-lettered-at": time.Now().UTC().Format(time.RFC3339)}
		if err := pub.Publish(pctx, "dead", d.Body, h, d.MessageId); err != nil {
			c.Log.Error("could not dead-letter; requeueing", "err", err)
			_ = d.Nack(false, true)
			return
		}
		_ = d.Ack(false)
	}
}
