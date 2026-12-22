// Package job defines what flows through the queue and how handlers report failure.
package job

import (
	"context"
	"encoding/json"
	"errors"
	"time"
)

// Job is the message body. ID is chosen by the producer and is the idempotency key:
// the same ID delivered twice must have its effect applied once.
type Job struct {
	ID        string          `json:"id"`
	Type      string          `json:"type"`
	Payload   json.RawMessage `json:"payload"`
	CreatedAt time.Time       `json:"created_at"`
}

// Validate rejects jobs that can never succeed, so they go to the DLQ instead of retrying forever.
func (j Job) Validate() error {
	if j.ID == "" {
		return errors.New("job has no id")
	}
	if j.Type == "" {
		return errors.New("job has no type")
	}
	return nil
}

// Handler does the actual work for one job type.
type Handler interface {
	Handle(ctx context.Context, j Job) error
}

// HandlerFunc adapts a function to Handler.
type HandlerFunc func(ctx context.Context, j Job) error

func (f HandlerFunc) Handle(ctx context.Context, j Job) error { return f(ctx, j) }

// permanentError marks a failure that retrying will not fix (bad input, unknown type).
type permanentError struct{ err error }

func (p permanentError) Error() string { return p.err.Error() }
func (p permanentError) Unwrap() error { return p.err }

// Permanent wraps err so the job goes straight to the dead-letter queue.
func Permanent(err error) error {
	if err == nil {
		return nil
	}
	return permanentError{err}
}

// IsPermanent reports whether err (or anything it wraps) was marked Permanent.
func IsPermanent(err error) bool {
	var p permanentError
	return errors.As(err, &p)
}
