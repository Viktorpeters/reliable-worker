// Package retry decides what happens to a job after a failed attempt.
package retry

import (
	"time"

	"github.com/viktorpeters/reliable-worker/internal/job"
)

// Action is the outcome of one attempt.
type Action int

const (
	Ack        Action = iota // done, remove from the queue
	Retry                    // park in a delay queue, then try again
	DeadLetter               // give up; keep it in the DLQ for a human
)

func (a Action) String() string {
	return [...]string{"ack", "retry", "dead_letter"}[a]
}

// Policy holds the retry schedule. Each delay is a separate RabbitMQ queue with a
// message TTL that dead-letters back into the work queue when it expires, so a
// waiting job holds no worker, no memory and no timer in this process.
type Policy struct {
	Delays []time.Duration
}

// Default is 5 s, 30 s, 2 min, 10 min: four retries, five attempts in total.
func Default() Policy {
	return Policy{Delays: []time.Duration{5 * time.Second, 30 * time.Second, 2 * time.Minute, 10 * time.Minute}}
}

// MaxAttempts is the first attempt plus one per delay.
func (p Policy) MaxAttempts() int { return len(p.Delays) + 1 }

// Decide returns what to do after attempt (1-based) ended with err, and for a
// retry, which delay tier to use.
func (p Policy) Decide(attempt int, err error) (Action, int) {
	switch {
	case err == nil:
		return Ack, -1
	case job.IsPermanent(err):
		return DeadLetter, -1
	case attempt >= p.MaxAttempts():
		return DeadLetter, -1
	default:
		return Retry, attempt - 1
	}
}
