package storagetest

import (
	"context"
	"slices"
	"time"

	exyron "github.com/DragonUncaged/exyron-go"
)

// pausePromises are about an exyron.Pauser.
func pausePromises() []promise {
	return []promise{
		{"Pause/one queue", "a paused queue hands out no jobs, and other queues do", pauseOneQueue},
		{"Pause/changes", "Pause and Resume return whether they changed anything", pauseChanges},
		{"Pause/everything else goes on", "during a pause jobs can be added, promoted and recovered, and claims confirmed and ended", pauseOnlyClaims},
	}
}

func pauseOneQueue(c *check) {
	pauser := c.pauser()
	other := c.job()
	other.Queue += " other"
	c.add(c.job(), other)
	_, err := pauser.Pause(c.ctx, c.queue)
	c.ok(err, "Pause")
	c.add(c.job())
	if claims := c.claim(5); len(claims) > 0 {
		c.broken("Claim returned %d jobs of the paused queue", len(claims))
	}
	if claims, err := c.store.Claim(c.ctx, other.Queue, 5); err != nil || len(claims) != 1 {
		c.broken("Claim from another queue returned %d jobs and the error %v, want 1", len(claims), err)
	}
	_, err = pauser.Resume(c.ctx, c.queue)
	c.ok(err, "Resume")
	if claims := c.claim(5); len(claims) != 2 {
		c.broken("Claim returned %d jobs after Resume, want 2", len(claims))
	}
}

func pauseChanges(c *check) {
	pauser := c.pauser()
	for i, step := range []struct {
		name            string
		do              func(context.Context, string) (bool, error)
		changed, paused bool
	}{
		{"Resume", pauser.Resume, false, false},
		{"Pause", pauser.Pause, true, true},
		{"Pause", pauser.Pause, false, true},
		{"Resume", pauser.Resume, true, false},
		{"Resume", pauser.Resume, false, false},
	} {
		changed, err := step.do(c.ctx, c.queue)
		c.ok(err, step.name)
		if changed != step.changed {
			c.broken("call %d, %s, returned %t, want %t", i+1, step.name, changed, step.changed)
		}
		paused, err := pauser.Paused(c.ctx, c.queue)
		c.ok(err, "Paused")
		if paused != step.paused {
			c.broken("Paused is %t after call %d, %s", paused, i+1, step.name)
		}
	}
}

func pauseOnlyClaims(c *check) {
	pauser := c.pauser()
	completed, retried, released, gone := c.held(), c.held(), c.held(), c.held()
	_, err := pauser.Pause(c.ctx, c.queue)
	c.ok(err, "Pause")

	if lost, err := c.store.Confirm(c.ctx, []exyron.Claim{completed, retried, released}); err != nil || len(lost) > 0 {
		c.broken("Confirm returned the ids %q and the error %v, want none", lost, err)
	}
	c.ok(c.store.Complete(c.ctx, completed, nil), "Complete")
	c.again(retried, 0)
	if back, err := c.store.Release(c.ctx, []exyron.Claim{released}, false); err != nil || len(back) != 1 {
		c.broken("Release returned the ids %q and the error %v, want one", back, err)
	}
	if back, err := c.store.Recover(c.ctx, c.queue, 0); err != nil || !slices.Equal(back, []string{gone.Job.ID}) {
		c.broken("Recover returned the ids %q and the error %v, want the one of the job that is still active, %q", back, err, gone.Job.ID)
	}
	delayed := c.job()
	delayed.RunAt = time.Now().Add(50 * time.Millisecond)
	c.add(delayed)
	c.until("the delayed job was promoted", func() bool {
		_, _, err := c.store.Promote(c.ctx, 100)
		c.ok(err, "Promote")
		return c.read(delayed.ID).Status == exyron.StatusPending
	})
	if claims := c.claim(5); len(claims) > 0 {
		c.broken("Claim returned %d jobs of the paused queue", len(claims))
	}

	_, err = pauser.Resume(c.ctx, c.queue)
	c.ok(err, "Resume")
	if got, want := ids(c.claim(5)), idsOf(retried.Job, released.Job, gone.Job, delayed); !sameIDs(got, want) {
		c.broken("after Resume, Claim returned the jobs %q, want %q", got, want)
	}
}

// waitPromises are about an exyron.Waiter.
func waitPromises() []promise {
	list := []promise{
		{"ClaimWait/job is there", "ClaimWait returns jobs that are ready at once, like Claim", waitNot},
		{"ClaimWait/limit", "ClaimWait returns at once with a limit below 1", waitLimit},
		{"ClaimWait/context", "ClaimWait returns the error of its context when that is over, and takes no job afterwards", waitContext},
		{"ClaimWait/context and job at once", "a job that ClaimWait has taken is returned, also when the context is over by then", waitContextAndJob},
		{"ClaimWait/several calls", "each of several calls that wait gets a job of its own", waitSeveral},
		{"ClaimWait/pause", "ClaimWait returns no job of a paused queue", waitPause},
		{"ClaimWait/unreadable job", "ClaimWait goes on after a job that cannot be read", waitUnreadable},
		{"ClaimWait/Close", "Close interrupts calls that wait", waitClose},
	}
	for _, arrival := range []struct {
		name string
		// prepare runs before ClaimWait, which finds no job then, and returns how one arrives.
		prepare func(c *check) (arrive func())
	}{
		{"added", func(c *check) func() { return func() { c.add(c.job()) } }},
		{"added with a priority", func(c *check) func() {
			job := c.job()
			job.Priority = 5
			return func() { c.add(job) }
		}},
		{"promoted", func(c *check) func() {
			return func() {
				job := c.job()
				job.RunAt = time.Now().Add(100 * time.Millisecond)
				c.add(job)
				c.until("the job was promoted", func() bool {
					_, _, err := c.store.Promote(c.ctx, 100)
					c.ok(err, "Promote")
					return c.read(job.ID).Status != exyron.StatusScheduled
				})
			}
		}},
		{"sent to another run", func(c *check) func() {
			claim := c.held()
			return func() { c.again(claim, 0) }
		}},
		{"released", func(c *check) func() {
			claim := c.held()
			return func() {
				_, err := c.store.Release(c.ctx, []exyron.Claim{claim}, false)
				c.ok(err, "Release")
			}
		}},
		{"recovered", func(c *check) func() {
			c.held()
			return func() {
				_, err := c.store.Recover(c.ctx, c.queue, 0)
				c.ok(err, "Recover")
			}
		}},
		{"in a queue that is resumed", func(c *check) func() {
			pauser := c.pauser()
			_, err := pauser.Pause(c.ctx, c.queue)
			c.ok(err, "Pause")
			c.add(c.job())
			return func() {
				_, err := pauser.Resume(c.ctx, c.queue)
				c.ok(err, "Resume")
			}
		}},
	} {
		list = append(list, promise{
			"ClaimWait/sees a job " + arrival.name,
			"ClaimWait sees a job that is " + arrival.name + " while it waits",
			func(c *check) {
				waiter := c.waiter()
				arrive := arrival.prepare(c)
				waiting := c.wait(waiter, c.ctx)
				waiting.goesOn(50 * time.Millisecond)
				arrive()
				waiting.gets(1)
			},
		})
	}
	return list
}

// waiting is a call of ClaimWait in a goroutine of its own.
type waiting struct {
	c      *check
	result chan waitResult
}

type waitResult struct {
	claims []exyron.Claim
	err    error
}

//nolint:revive // The context is the one to wait with, and not the one of this call.
func (c *check) wait(waiter exyron.Waiter, ctx context.Context) waiting {
	w := waiting{c, make(chan waitResult, 1)}
	go func() {
		claims, err := waiter.ClaimWait(ctx, c.queue, 1)
		w.result <- waitResult{claims, err}
	}()
	return w
}

// goesOn checks that the call still waits after some time.
func (w waiting) goesOn(d time.Duration) {
	w.c.Helper()
	select {
	case r := <-w.result:
		w.c.stop("ClaimWait returned %d jobs and the error %v, but no job was ready", len(r.claims), r.err)
	case <-time.After(d):
	}
}

func (w waiting) returns() waitResult {
	w.c.Helper()
	select {
	case r := <-w.result:
		return r
	case <-time.After(w.c.patience):
		w.c.stop("ClaimWait still waits after %v", w.c.patience)
		return waitResult{}
	}
}

// gets checks that the call returns this many jobs, and returns them.
func (w waiting) gets(n int) []exyron.Claim {
	w.c.Helper()
	r := w.returns()
	if r.err != nil || len(r.claims) != n {
		w.c.stop("ClaimWait returned %d jobs and the error %v, want %d jobs", len(r.claims), r.err, n)
	}
	return r.claims
}

func waitNot(c *check) {
	waiter := c.waiter()
	jobs := c.jobs(3)
	jobs[2].Priority = 1
	c.add(jobs...)
	claims, err := waiter.ClaimWait(c.ctx, c.queue, 2)
	c.ok(err, "ClaimWait")
	// It may return fewer than there are.
	if want := idsOf(jobs[2], jobs[0]); len(claims) == 0 || !slices.Equal(ids(claims), want[:len(claims)]) {
		c.stop("ClaimWait returned the jobs %q, want %q", ids(claims), want)
	}
	for _, claim := range claims {
		if claim.Job.Status != exyron.StatusActive || claim.Job.StartedAt.IsZero() {
			c.broken("the job is %q with the StartedAt %v", claim.Job.Status, claim.Job.StartedAt)
		}
		c.ok(c.store.Complete(c.ctx, claim, nil), "Complete")
	}
}

func waitLimit(c *check) {
	waiter := c.waiter()
	c.add(c.job())
	for _, limit := range []int{0, -1} {
		if claims, err := waiter.ClaimWait(c.ctx, c.queue, limit); err != nil || len(claims) > 0 {
			c.broken("ClaimWait with a limit of %d returned %d jobs and the error %v", limit, len(claims), err)
		}
	}
	if claims := c.claim(5); len(claims) != 1 {
		c.broken("after that Claim returned %d jobs, want 1", len(claims))
	}
}

func waitContext(c *check) {
	waiter := c.waiter()
	ctx, cancel := context.WithTimeout(c.ctx, 100*time.Millisecond)
	defer cancel()
	if r := c.wait(waiter, ctx).returns(); len(r.claims) > 0 || r.err == nil {
		c.stop("ClaimWait returned %d jobs and the error %v from an empty queue", len(r.claims), r.err)
	} else {
		c.is(r.err, context.DeadlineExceeded, "ClaimWait")
	}
	c.add(c.job())
	time.Sleep(50 * time.Millisecond)
	if claims := c.claim(1); len(claims) != 1 {
		c.broken("a job that was added after ClaimWait returned cannot be claimed")
	}
}

func waitContextAndJob(c *check) {
	waiter := c.waiter()
	for i := range 20 {
		ctx, cancel := context.WithCancel(c.ctx)
		waiting := c.wait(waiter, ctx)
		time.Sleep(5 * time.Millisecond)
		go func() {
			time.Sleep(time.Duration(i*25) * time.Microsecond)
			cancel()
		}()
		c.add(c.job())
		r := waiting.returns()
		if len(r.claims) > 0 {
			c.ok(r.err, "ClaimWait together with a job")
		} else {
			c.is(r.err, context.Canceled, "ClaimWait")
			r.claims = append(r.claims, c.claimOne()) // The job must be there for others.
		}
		c.ok(c.store.Complete(c.ctx, r.claims[0], nil), "Complete")
		cancel()
	}
}

func waitSeveral(c *check) {
	waiter := c.waiter()
	const calls = 5
	var all []waiting
	for range calls {
		all = append(all, c.wait(waiter, c.ctx))
	}
	all[0].goesOn(50 * time.Millisecond)
	jobs := c.jobs(calls)
	c.add(jobs[:3]...)
	for _, job := range jobs[3:] {
		c.add(job)
	}
	var got []string
	for _, waiting := range all {
		got = append(got, ids(waiting.gets(1))...)
	}
	if !sameIDs(got, idsOf(jobs...)) {
		c.broken("%d calls got the jobs %q, want %q", calls, got, idsOf(jobs...))
	}
}

func waitPause(c *check) {
	waiter, pauser := c.waiter(), c.pauser()
	waiting := c.wait(waiter, c.ctx)
	waiting.goesOn(50 * time.Millisecond)
	_, err := pauser.Pause(c.ctx, c.queue)
	c.ok(err, "Pause")
	c.add(c.job())
	waiting.goesOn(200 * time.Millisecond)
	_, err = pauser.Resume(c.ctx, c.queue)
	c.ok(err, "Resume")
	waiting.gets(1)
}

func waitClose(c *check) {
	waiter := c.waiter()
	waiting := c.wait(waiter, c.ctx)
	waiting.goesOn(50 * time.Millisecond)
	c.ok(c.store.Close(), "Close")
	r := waiting.returns()
	c.is(r.err, exyron.ErrStoreClosed, "ClaimWait")
	_, err := waiter.ClaimWait(c.ctx, c.queue, 0)
	c.is(err, exyron.ErrStoreClosed, "ClaimWait with a limit of 0 after Close")
	if len(r.claims) > 0 {
		c.broken("ClaimWait returned a job from an empty queue")
	}
}

func waitUnreadable(c *check) {
	waiter := c.waiter()
	jobs := c.jobs(2)
	jobs[0].RunAt = time.Now().Add(100 * time.Millisecond)
	c.add(jobs[0])
	c.spoil(jobs[0])
	waiting := c.wait(waiter, c.ctx)
	c.until("the job that cannot be read is dead", func() bool {
		_, _, err := c.store.Promote(c.ctx, 100)
		c.ok(err, "Promote")
		return c.read(jobs[0].ID).Status == exyron.StatusDead
	})
	c.gaveUp(jobs[0])
	waiting.goesOn(50 * time.Millisecond)
	c.add(jobs[1])
	if got := waiting.gets(1)[0].Job.ID; got != jobs[1].ID {
		c.broken("ClaimWait returned the job %q, want %q", got, jobs[1].ID)
	}
}
