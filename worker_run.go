package exyron

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"runtime/debug"
	"time"
)

var errGoexit = errors.New("the handler ended its goroutine with runtime.Goexit, as FailNow of a test does")

// runJobs is the goroutine of a slot. If left is not nil, it takes the slot over from one that
// was left behind, and first settles that job's outcome before taking another job.
func (q *workQueue) runJobs(left *attempt, cause error) {
	const (
		goexit = iota
		stopped
		leftBehind
	)
	end := goexit
	defer func() {
		switch end {
		case goexit:
			go q.runJobs(nil, nil)
		case stopped:
			q.session.update(func() { q.session.live-- })
		case leftBehind: // Another goroutine has the slot and is counted in place of this one.
		}
	}()
	if left != nil {
		q.conclude(left, nil, nil, cause)
	}
	for {
		select {
		case <-q.session.asking.Done():
			end = stopped
			return
		case a := <-q.ready:
			q.run(a, func() { end = leftBehind })
			if end == leftBehind {
				return
			}
		}
	}
}

// run runs one job. It calls leftBehind if the slot went to another goroutine meanwhile.
func (q *workQueue) run(a *attempt, leftBehind func()) {
	handler := q.session.handlers[a.Name]
	if handler == nil {
		if q.take(a, waiting) {
			// The text is the one of the Node version.
			q.conclude(a, nil, Permanent(fmt.Errorf("No handler registered for job %q", a.Name)), nil) //nolint:staticcheck // see above
		}
		return
	}
	ctx, cancel := context.WithCancelCause(q.values)
	defer cancel(nil)
	if a.timeout != 0 {
		var stop context.CancelFunc
		ctx, stop = context.WithDeadlineCause(ctx, time.Now().Add(a.timeout), ErrJobTimeout)
		defer stop()
	}
	if !q.begin(a, cancel) {
		return
	}

	var result json.RawMessage
	err := errGoexit // unless the handler returns or panics
	unwatch := func() bool { return true }
	defer func() { // also after runtime.Goexit
		unwatch()
		cause := context.Cause(ctx)
		if !q.take(a, running) {
			q.returnedLate()
			leftBehind()
			return
		}
		q.conclude(a, result, err, cause)
	}()
	q.session.emit(JobStarted{a.JobInfo})
	// Not before, so that the event for the end does not overtake the one for the start.
	unwatch = context.AfterFunc(ctx, func() { q.leave(a, context.Cause(ctx)) }) //nolint:contextcheck // ctx is over
	result, err = protect(ctx, handler, a.job)
}

// protect calls a handler, unless ctx is over, and turns a panic into an error.
func protect(ctx context.Context, handler Handler, job *Job) (result json.RawMessage, err error) {
	defer func() {
		if value := recover(); value != nil {
			result, err = nil, &PanicError{Value: value, Stack: debug.Stack()}
		}
	}()
	if ctx.Err() != nil {
		return nil, context.Cause(ctx)
	}
	return handler(ctx, job)
}

// leave is called when the context of a running job has ended. The slot does not wait for the
// handler: this goroutine takes it over.
func (q *workQueue) leave(a *attempt, cause error) {
	if errors.Is(cause, ErrShutdown) {
		return // The stop takes the job, after some time for the handler.
	}
	if q.takeLeft(a) {
		q.runJobs(a, cause)
	}
}
