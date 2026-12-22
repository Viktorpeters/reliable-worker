// Package handlers contains example job handlers.
package handlers

import (
	"context"
	"encoding/json"
	"errors"
	"math/rand/v2"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/viktorpeters/reliable-worker/internal/job"
)

// ErrTransient simulates a flaky downstream (an SMTP timeout, a 503 from an API).
var ErrTransient = errors.New("downstream temporarily unavailable")

// Email simulates sending an email. FailRate is the chance of a transient failure.
//
// The side effect is recorded with SET NX on a key derived from the job ID, so the
// effect itself is idempotent. That is the other half of "effectively once": even if
// the worker dies after sending and before marking the job done, the retry does not
// send twice.
type Email struct {
	Redis    *redis.Client
	FailRate float64
}

type emailPayload struct {
	To      string `json:"to"`
	Subject string `json:"subject"`
}

func (e Email) Handle(ctx context.Context, j job.Job) error {
	var p emailPayload
	if err := json.Unmarshal(j.Payload, &p); err != nil || p.To == "" {
		return job.Permanent(errors.New("payload needs a \"to\" address"))
	}
	select {
	case <-time.After(time.Duration(20+rand.IntN(60)) * time.Millisecond):
	case <-ctx.Done():
		return ctx.Err()
	}
	if rand.Float64() < e.FailRate {
		return ErrTransient
	}
	if e.Redis == nil {
		return nil
	}
	created, err := e.Redis.SetNX(ctx, "effect:email:"+j.ID, p.To, 7*24*time.Hour).Result()
	if err != nil {
		return err
	}
	if created {
		return e.Redis.Incr(ctx, "effects:applied").Err()
	}
	return e.Redis.Incr(ctx, "effects:skipped_duplicate").Err()
}
