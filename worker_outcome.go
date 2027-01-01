package exyron

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"

	"github.com/DragonUncaged/exyron-go/internal/nextrun"
)

// conclude decides what becomes of a job whose run is over, and stores it. The caller has set
// its state to ending. cause is why its context ended, if it did.
func (q *workQueue) conclude(a *attempt, result json.RawMessage, err, cause error) {
	switch {
	case errors.Is(cause, ErrClaimLost):
		q.finish(a)
		q.session.emit(JobClaimLost{a.JobInfo})
		return
	case errors.Is(cause, ErrJobTimeout):
		result, err = nil, ErrJobTimeout
	case errors.Is(cause, ErrShutdown) && err != nil && !decidesItself(err):
		q.handBack([]*attempt{a}, true)
		return
	}
	q.session.emit(q.settle(a, result, err))
}

// decidesItself reports whether an error comes from Permanent or RetryAfter.
func decidesItself(err error) (yes bool) {
	defer func() { _ = recover() }() // The methods of err can panic, see decide.
	if _, permanent := errors.AsType[*nextrun.PermanentError](err); permanent {
		return true
	}
	_, retry := errors.AsType[*nextrun.RetryError](err)
	return retry
}

// settle stores the outcome of a run and returns the event that tells about it.
func (q *workQueue) settle(a *attempt, result json.RawMessage, err error) Event {
	defer q.finish(a)
	s := q.session
	if err == nil {
		if err = CheckResult(result); err == nil {
			var next *Claim
			if next, err = q.complete(a, result); next != nil {
				q.follow(a, *next)
			}
			if !errors.Is(err, ErrInvalidJob) {
				return q.outcome(a, JobCompleted{a.JobInfo}, err)
			}
		}
		err = fmt.Errorf("the handler returned a result that cannot be stored: %w", err)
	}

	failure := failureAfter(a.rules, err)
	var event Event = JobDead{a.JobInfo, err}
	if failure.Status == StatusPending {
		event = JobRetried{a.JobInfo, failure.Delay, err}
	}
	return q.outcome(a, event, s.insist("Fail", q.name, q.unlessStored(a, func(ctx context.Context) error {
		return s.store.Fail(ctx, a.claim, failure)
	})))
}

// complete stores the result of a job. If it can, it also claims the next job for the same slot. It
// does so only with the first try: when that one failed, it may have claimed a job already.
func (q *workQueue) complete(a *attempt, result json.RawMessage) (next *Claim, err error) {
	s := q.session
	chain := s.chainer != nil && q.mayClaim()
	err = s.insist("Complete", q.name, q.unlessStored(a, func(ctx context.Context) (err error) {
		if !chain {
			return s.store.Complete(ctx, a.claim, result)
		}
		chain = false
		next, err = s.chainer.CompleteAndClaim(ctx, a.claim, result, q.name)
		return err
	}))
	return next, err
}

// mayClaim reports whether a job that is claimed now could start.
func (q *workQueue) mayClaim() bool {
	if q.session.stopping() || q.session.isBroken() {
		return false
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.open()
}

// failureAfter asks nextrun what becomes of a job after a run that failed with err, and returns
// it as a store is told. [FailureAfter] is the same for programs that have no Worker.
func failureAfter(rules nextrun.Run, err error) Failure {
	decision := decide(rules, err)
	failure := Failure{Status: StatusDead}
	if decision.Outcome == nextrun.Retry {
		failure = Failure{Status: StatusPending, Delay: decision.Delay}
	}
	if decision.Reason != nil {
		failure.Err = decision.Reason
	}
	return failure
}

// decide asks nextrun. The methods of an error can panic, for example those of a nil
// pointer, so the reason is replaced by its text before a store sees it.
func decide(rules nextrun.Run, err error) (decision nextrun.Decision) {
	defer func() {
		if value := recover(); value != nil {
			decision = nextrun.Decide(rules, errors.New(panicText(value)), rand.Float64)
		}
	}()
	decision = nextrun.Decide(rules, err, rand.Float64)
	if decision.Reason != nil {
		decision.Reason = errors.New(decision.Reason.Error())
	}
	return decision
}

// outcome returns the event for what the store said.
func (q *workQueue) outcome(a *attempt, stored Event, err error) Event {
	switch {
	case err == nil:
		return stored
	case errors.Is(err, ErrClaimLost):
		return JobClaimLost{a.JobInfo}
	default:
		q.session.stranded(1, err)
		return OutcomeNotStored{a.JobInfo, err}
	}
}

// unlessStored wraps a call that ends the claim of a job. When an earlier try failed, that one
// can have ended the claim, and only the record tells.
func (q *workQueue) unlessStored(a *attempt, end func(context.Context) error) func(context.Context, bool) error {
	return func(ctx context.Context, unsure bool) error {
		err := end(ctx)
		if !unsure || !errors.Is(err, ErrClaimLost) {
			return err
		}
		job, readErr := q.session.store.Job(ctx, a.ID)
		switch {
		case errors.Is(readErr, ErrJobNotFound):
			return err
		case readErr != nil:
			return fmt.Errorf("Job while checking whether the outcome was stored: %w", readErr)
		case job.Status != StatusActive && job.StartedAt.Equal(a.startedAt):
			return nil // Giving a job back or claiming it again would have changed StartedAt.
		default:
			return err
		}
	}
}

// handBack gives jobs back to the queue. started says that their runs count as attempts.
func (q *workQueue) handBack(list []*attempt, started bool) {
	for _, e := range q.release(list, started) {
		q.session.emit(e)
	}
}

// release does the work of handBack and returns the events that tell about it.
func (q *workQueue) release(list []*attempt, started bool) []Event {
	defer func() {
		for _, a := range list {
			q.finish(a)
		}
	}()
	s := q.session
	claims := claimsOf(list)
	back := make(map[string]bool, len(list))
	err := s.insist("Release", q.name, func(ctx context.Context, unsure bool) error {
		released, err := s.store.Release(ctx, claims, started)
		if err != nil {
			return err
		}
		for _, a := range list {
			back[a.ID] = unsure // An earlier try can have given it back.
		}
		for _, id := range released {
			back[id] = true
		}
		return nil
	})
	var events []Event
	returned := 0
	for _, a := range list {
		var event Event = JobReturned{a.JobInfo}
		switch {
		case err != nil:
			event = OutcomeNotStored{a.JobInfo, err}
		case !back[a.ID]:
			event = JobClaimLost{a.JobInfo}
		default:
			returned++
		}
		if started {
			events = append(events, event)
		}
	}
	if err != nil {
		s.stranded(len(list), err)
	}
	s.returned(returned)
	return events
}
