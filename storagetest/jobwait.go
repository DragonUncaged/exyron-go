package storagetest

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	exyron "github.com/DragonUncaged/exyron-go"
	"github.com/DragonUncaged/exyron-go/internal/ulid"
)

// jobWaitPromises are about an exyron.JobWaiter.
func jobWaitPromises() []promise {
	list := []promise{
		{"JobWait/not found", "JobWait returns ErrJobNotFound at once for an id that is not in the store", jobWaitNotFound},
		{"JobWait/other runs", "JobWait goes on while the job gets another run, however it comes to that", jobWaitOtherRuns},
		{"JobWait/several calls", "each of several calls that wait gets the job it asked for, and a copy of its own", jobWaitSeveral},
		{"JobWait/context", "JobWait returns the error of its context when that is over, and the job goes on", jobWaitContext},
		{"JobWait/Close", "Close interrupts calls that wait for a job", jobWaitClose},
	}
	for _, end := range []struct {
		status exyron.Status
		end    func(*check, exyron.Claim) error
	}{
		{exyron.StatusCompleted, func(c *check, claim exyron.Claim) error {
			return c.store.Complete(c.ctx, claim, json.RawMessage(`{"n":[1,"two"]}`))
		}},
		{exyron.StatusDead, func(c *check, claim exyron.Claim) error {
			return c.store.Fail(c.ctx, claim, exyron.Failure{Status: exyron.StatusDead, Err: errors.New("no luck")})
		}},
		{exyron.StatusFailed, func(c *check, claim exyron.Claim) error {
			return c.store.Fail(c.ctx, claim, exyron.Failure{Status: exyron.StatusFailed, Err: errors.New("no use")})
		}},
	} {
		status := string(end.status)
		list = append(list, promise{
			"JobWait/is " + status + " already",
			"JobWait returns a job that is " + status + " at once, as Job does",
			func(c *check) {
				waiter, claim := c.jobWaiter(), c.held()
				c.ok(end.end(c, claim), "the call that ends the job")
				c.waitFor(waiter, c.ctx, claim.Job.ID).gets(end.status)
			},
		}, promise{
			"JobWait/becomes " + status,
			"JobWait returns a job once it is " + status + ", as Job does",
			func(c *check) {
				waiter, claim := c.jobWaiter(), c.held()
				waiting := c.waitFor(waiter, c.ctx, claim.Job.ID)
				waiting.goesOn(50 * time.Millisecond)
				c.ok(end.end(c, claim), "the call that ends the job")
				waiting.gets(end.status)
			},
		})
	}
	return list
}

// jobWaiting is a call of JobWait in a goroutine of its own.
type jobWaiting struct {
	c      *check
	id     string
	result chan jobWaitResult
}

type jobWaitResult struct {
	job *exyron.Job
	err error
}

//nolint:revive // The context is the one to wait with, and not the one of this call.
func (c *check) waitFor(waiter exyron.JobWaiter, ctx context.Context, id string) jobWaiting {
	w := jobWaiting{c, id, make(chan jobWaitResult, 1)}
	go func() {
		job, err := waiter.JobWait(ctx, id)
		w.result <- jobWaitResult{job, err}
	}()
	return w
}

// goesOn checks that the call still waits after some time.
func (w jobWaiting) goesOn(d time.Duration) {
	w.c.Helper()
	select {
	case r := <-w.result:
		w.c.stop("JobWait returned the job %+v and the error %v, but the job had not ended", r.job, r.err)
	case <-time.After(d):
	}
}

func (w jobWaiting) returns() jobWaitResult {
	w.c.Helper()
	select {
	case r := <-w.result:
		return r
	case <-time.After(w.c.patience):
		w.c.stop("JobWait still waits after %v", w.c.patience)
		return jobWaitResult{}
	}
}

// gets checks that the call returns the job as it is in the store, and returns it.
func (w jobWaiting) gets(want exyron.Status) *exyron.Job {
	w.c.Helper()
	r := w.returns()
	if r.err != nil || r.job == nil {
		w.c.stop("JobWait returned the job %v and the error %v, want one that is %q", r.job, r.err, want)
	}
	if r.job.Status != want {
		w.c.stop("JobWait returned a job that is %q, want %q", r.job.Status, want)
	}
	if diff := differences(r.job, w.c.read(w.id)); diff != "" {
		w.c.stop("JobWait returned another job than Job does:\n%s", diff)
	}
	return r.job
}

// refuses checks that the call returns this error and no job.
func (w jobWaiting) refuses(want error) {
	w.c.Helper()
	r := w.returns()
	w.c.is(r.err, want, "JobWait")
	if r.job != nil {
		w.c.broken("JobWait returned a job with its error: %+v", r.job)
	}
}

func jobWaitNotFound(c *check) {
	c.waitFor(c.jobWaiter(), c.ctx, "missing "+ulid.New()).refuses(exyron.ErrJobNotFound)
}

func jobWaitOtherRuns(c *check) {
	waiter := c.jobWaiter()
	job := c.job()
	job.RunAt = time.Now().Add(30 * time.Millisecond)
	c.add(job)
	waiting := c.waitFor(waiter, c.ctx, job.ID)
	// next returns the claim of the next run, and looks whether the call still waits.
	next := func() exyron.Claim {
		var claims []exyron.Claim
		c.until("the job can be claimed", func() bool {
			_, _, err := c.store.Promote(c.ctx, 100)
			c.ok(err, "Promote")
			claims = c.claim(1)
			return len(claims) == 1
		})
		waiting.goesOn(20 * time.Millisecond)
		return claims[0]
	}
	c.again(next(), 0)
	c.again(next(), 30*time.Millisecond)
	_, err := c.store.Release(c.ctx, []exyron.Claim{next()}, true)
	c.ok(err, "Release")
	next()
	_, err = c.store.Recover(c.ctx, c.queue, 0)
	c.ok(err, "Recover")
	c.ok(c.store.Complete(c.ctx, next(), nil), "Complete")
	waiting.gets(exyron.StatusCompleted)
}

func jobWaitSeveral(c *check) {
	waiter := c.jobWaiter()
	claims := []exyron.Claim{c.held(), c.held(), c.held()}
	var all [][2]jobWaiting
	for _, claim := range claims {
		id := claim.Job.ID
		all = append(all, [2]jobWaiting{c.waitFor(waiter, c.ctx, id), c.waitFor(waiter, c.ctx, id)})
	}
	for i := len(claims) - 1; i >= 0; i-- {
		for _, waiting := range all[i] {
			waiting.goesOn(20 * time.Millisecond)
		}
		c.ok(c.store.Complete(c.ctx, claims[i], nil), "Complete")
		scribble(all[i][0].gets(exyron.StatusCompleted))
		all[i][1].gets(exyron.StatusCompleted)
	}
}

func jobWaitContext(c *check) {
	waiter, claim := c.jobWaiter(), c.held()
	ctx, cancel := context.WithTimeout(c.ctx, 100*time.Millisecond)
	defer cancel()
	c.waitFor(waiter, ctx, claim.Job.ID).refuses(context.DeadlineExceeded)
	ctx, cancel = context.WithCancel(c.ctx)
	waiting := c.waitFor(waiter, ctx, claim.Job.ID)
	waiting.goesOn(20 * time.Millisecond)
	cancel()
	waiting.refuses(context.Canceled)
	c.ok(c.store.Complete(c.ctx, claim, nil), "Complete after the calls of JobWait")
	c.waitFor(waiter, c.ctx, claim.Job.ID).gets(exyron.StatusCompleted)
}

func jobWaitClose(c *check) {
	waiter, claim := c.jobWaiter(), c.held()
	waiting := c.waitFor(waiter, c.ctx, claim.Job.ID)
	waiting.goesOn(50 * time.Millisecond)
	c.ok(c.store.Close(), "Close")
	waiting.refuses(exyron.ErrStoreClosed)
}
