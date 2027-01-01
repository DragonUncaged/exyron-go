package exyron

import (
	"errors"
	"fmt"
	"time"

	"github.com/DragonUncaged/exyron-go/internal/nextrun"
)

// ErrJobTimeout is the error of a run that took longer than the job's Timeout. The
// job is retried like after any other error.
var ErrJobTimeout = errors.New("[JOB_TIMEOUT] Handler timeout")

// Permanent marks an error that another run cannot help. A handler that returns it,
// also wrapped in another error, sends the job to the dead letters at once.
// Permanent(nil) is nil.
func Permanent(err error) error {
	if err == nil {
		return nil
	}
	return &nextrun.PermanentError{Err: err}
}

// RetryAfter asks for another run after d, in place of the job's backoff. It works
// also when it is wrapped in another error, unless that holds a Permanent error too.
//
// This is a request and not a failure, so MaxAttempts does not limit it. A handler
// that must stop at some point has to look at the job's Attempt.
//
// The text of err is stored as the job's error. With a nil err nothing is stored,
// and the job keeps the error it had.
func RetryAfter(d time.Duration, err error) error {
	return &nextrun.RetryError{After: d, Err: err}
}

// FailureAfter returns what becomes of a job after a run that failed with err, by the rules that
// a [Worker] follows. A [Permanent] error sends the job to the dead letters. A [RetryAfter] error
// gives it another run after that time. Any other error gives it another run after the delay of
// its backoff, unless its Attempt has reached MaxAttempts: then it goes to the dead letters too.
// The job is the one of the claim, or as the store has it while the claim holds.
//
// It is for a program that runs jobs without a Worker and ends their claims itself with Fail of
// [Claimer], as the gRPC server of the package rpc does for workers in other languages. It
// decides only, and changes nothing. With a nil err it returns the zero Failure, which no store
// takes.
func FailureAfter(job *Job, err error) Failure {
	if err == nil {
		return Failure{}
	}
	return failureAfter(rulesOf(job), err)
}

// PanicError is the error of a run that panicked. The job is retried like after any
// other error. If the handler panicked with an error, PanicError wraps it.
type PanicError struct {
	// Value is what the handler passed to panic.
	Value any
	// Stack is the stack of the goroutine that panicked, for a log. It is not
	// stored with the job.
	Stack []byte
}

// Error returns the value of the panic as text, without the stack.
func (e *PanicError) Error() string { return panicText(e.Value) }

func panicText(value any) (text string) {
	defer func() {
		if recover() != nil {
			text = fmt.Sprintf("panic: %T (could not format value)", value)
		}
	}()
	if err, ok := value.(error); ok {
		return "panic: " + err.Error()
	}
	return fmt.Sprintf("panic: %v", value)
}

// Unwrap returns the value of the panic if it is an error.
func (e *PanicError) Unwrap() error {
	err, _ := e.Value.(error)
	return err
}
