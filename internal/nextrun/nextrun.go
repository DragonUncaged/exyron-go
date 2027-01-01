// Package nextrun decides what happens to a job after a run. It does no work of its
// own and knows no store, so that every kind of worker follows the same rules.
//
// The root package imports it, so it cannot import the root package.
package nextrun

import (
	"errors"
	"math"
	"strings"
	"time"

	"github.com/DragonUncaged/exyron-go/internal/millis"
)

// PermanentError is what exyron.Permanent returns.
type PermanentError struct{ Err error }

func (e *PermanentError) Error() string { return e.Err.Error() }
func (e *PermanentError) Unwrap() error { return e.Err }

// RetryError is what exyron.RetryAfter returns. Err may be nil.
type RetryError struct {
	After time.Duration
	Err   error
}

func (e *RetryError) Error() string {
	if e.Err == nil {
		return "retry after " + e.After.String()
	}
	return e.Err.Error()
}
func (e *RetryError) Unwrap() error { return e.Err }

// Run holds the fields of a job that decide what happens after a run. The names and
// their meaning are those of exyron.Job.
type Run struct {
	Attempt       int
	MaxAttempts   int
	Backoff       string
	BackoffBase   *time.Duration
	BackoffCap    *time.Duration
	BackoffJitter *bool
}

// Outcome is what becomes of the job.
type Outcome int

// The outcomes of a run.
const (
	Complete Outcome = iota
	Retry
	DeadLetter
)

// Decision says what to do with a job after a run.
type Decision struct {
	Outcome Outcome
	// Delay is how long a retry waits, in whole milliseconds.
	Delay time.Duration
	// Reason is the error whose text is stored, which is never blank. If it is nil, none is.
	Reason error
}

// Decide returns what happens after a run that returned err. random returns a number
// from 0 up to but not including 1, and is called only for a delay with jitter.
//
// The Node version also looks for words in the text of an error, and dead-letters one
// that contains "invalid". That is left out on purpose: here a handler says so with
// exyron.Permanent.
func Decide(run Run, err error, random func() float64) Decision {
	if err == nil {
		return Decision{Outcome: Complete}
	}
	if _, ok := errors.AsType[*PermanentError](err); ok {
		return Decision{Outcome: DeadLetter, Reason: reason(err)}
	}
	if retry, ok := errors.AsType[*RetryError](err); ok {
		decision := Decision{Outcome: Retry, Delay: whole(math.Ceil(millis.Of(retry.After)))}
		if retry.Err != nil {
			decision.Reason = reason(err)
		}
		return decision
	}
	if run.Attempt >= run.MaxAttempts {
		return Decision{Outcome: DeadLetter, Reason: reason(err)}
	}
	return Decision{Outcome: Retry, Delay: delay(run, random), Reason: reason(err)}
}

// reason returns err, or if its text is blank, an error with the text that the Node version
// stores for one without a message.
func reason(err error) error {
	if strings.TrimSpace(err.Error()) == "" {
		return errors.New("Error")
	}
	return err
}

// delay returns how long to wait after a run that failed. Each step is the one of the
// Node version, in the same order, so that the same numbers give the same delay.
func delay(run Run, random func() float64) time.Duration {
	base, limit := 1000.0, 300_000.0
	if run.BackoffBase != nil {
		base = millis.Of(*run.BackoffBase)
	}
	if run.BackoffCap != nil {
		limit = millis.Of(*run.BackoffCap)
	}

	var ms float64
	switch run.Backoff {
	case "fixed":
		ms = base
	case "linear":
		ms = base * float64(run.Attempt)
	default:
		ms = math.Ldexp(base, run.Attempt-1)
	}
	ms = min(ms, limit)

	if run.BackoffJitter == nil || *run.BackoffJitter {
		spread := ms * 0.25
		// The conversion keeps the compiler from joining the product and the sum into
		// one instruction, which rounds once where JavaScript rounds twice.
		ms = ms - spread + float64(random()*spread*2)
	}
	return whole(math.Round(ms))
}

// whole returns a number of milliseconds as a delay that is not negative.
func whole(ms float64) time.Duration {
	return max(0, millis.Duration(ms))
}
