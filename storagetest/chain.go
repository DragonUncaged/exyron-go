package storagetest

import (
	"context"
	"encoding/json"
	"math/rand/v2"
	"time"

	exyron "github.com/DragonUncaged/exyron-go"
)

// chainPromises are about an exyron.CompleteClaimer.
func chainPromises() []promise {
	return []promise{
		{"CompleteAndClaim/does both", "CompleteAndClaim completes a job as Complete does, and returns the next one as Claim does", chainBoth},
		{"CompleteAndClaim/no next job", "that there is no next job is no error, and the job is completed", chainNoNext},
		{"CompleteAndClaim/another queue", "the next job comes from the queue that is named, whatever queue the completed one was in", chainOtherQueue},
		{"CompleteAndClaim/refused", "if the completion is refused, nothing is claimed", chainRefused},
		{"CompleteAndClaim/invalid result", "a result that is not JSON in UTF-8 is refused, the claim stays intact and nothing is claimed", chainInvalidResult},
		{"CompleteAndClaim/invalid queue", "a queue that is named job or lock is refused, and then nothing is completed", chainInvalidQueue},
		{"CompleteAndClaim/pause", "the job is completed during a pause, and no job of the paused queue comes with that", chainPause},
		{"CompleteAndClaim/cut short", "a call that was cut short loses no job, and none is handed out after it was completed", chainCutShort},
		{"CompleteAndClaim/unreadable job", "a next job that cannot be read goes to the dead letters, and the completion works", chainUnreadable},
	}
}

func (c *check) completeClaimer() exyron.CompleteClaimer {
	c.Helper()
	chainer, ok := c.store.(exyron.CompleteClaimer)
	if !ok {
		c.Skip("skipped: this store is not an exyron.CompleteClaimer")
	}
	return chainer
}

// noNext checks that a call completed a job and claimed none.
func (c *check) noNext(claim exyron.Claim, next *exyron.Claim, err error) {
	c.Helper()
	c.ok(err, "CompleteAndClaim")
	if next != nil {
		c.broken("CompleteAndClaim returned the job %q, want none", next.Job.ID)
	}
	if got := c.read(claim.Job.ID).Status; got != exyron.StatusCompleted {
		c.broken("the job is %q after CompleteAndClaim", got)
	}
}

// keeps checks that a refused call left both the job and the one that waits as they were.
func (c *check) keeps(claimed, waiting *exyron.Job, next *exyron.Claim) {
	c.Helper()
	if next != nil {
		c.broken("the refused call returned the job %q", next.Job.ID)
	}
	if diff := differences(c.read(claimed.ID), claimed); diff != "" {
		c.broken("the refused call changed the job:\n%s", diff)
	}
	if got := c.read(waiting.ID).Status; got != exyron.StatusPending {
		c.broken("after the refused call, the job that waited is %q", got)
	}
}

func chainBoth(c *check) {
	chainer := c.completeClaimer()
	claim := c.held()
	jobs := c.jobs(3)
	jobs[2].Priority = 5
	c.add(jobs...)
	for _, want := range []*exyron.Job{jobs[2], jobs[0], jobs[1]} {
		before := time.Now().Truncate(time.Millisecond)
		result := json.RawMessage(`{"for":"` + want.ID + `"}`)
		active := c.read(want.ID)
		next, err := chainer.CompleteAndClaim(c.ctx, claim, result, c.queue)
		c.ok(err, "CompleteAndClaim")

		got, completed := c.read(claim.Job.ID), *claim.Job
		if at := got.CompletedAt; at.Before(before) || at.After(time.Now()) {
			c.broken("CompletedAt is %v, but the job was completed after %v", at, before)
		}
		completed.Status, completed.CompletedAt, completed.Result = exyron.StatusCompleted, got.CompletedAt, result
		if diff := differences(got, &completed); diff != "" {
			c.broken("the job is not the one that was claimed with its result:\n%s", diff)
		}

		if next == nil {
			c.stop("CompleteAndClaim returned no job, want %q", want.ID)
		}
		if next.Job.ID != want.ID {
			c.stop("CompleteAndClaim returned the job %q, want %q", next.Job.ID, want.ID)
		}
		if at := next.Job.StartedAt; at.Before(before) || at.After(time.Now()) {
			c.broken("StartedAt is %v, but the job was claimed after %v", at, before)
		}
		active.Status, active.StartedAt = exyron.StatusActive, next.Job.StartedAt
		if diff := differences(next.Job, active); diff != "" {
			c.broken("the claimed job differs from the one that waited in more than Status and StartedAt:\n%s", diff)
		}
		if diff := differences(c.read(want.ID), next.Job); diff != "" {
			c.broken("the job in the store differs from the one in the claim:\n%s", diff)
		}
		if waiting := c.read(jobs[1].ID).Status; want != jobs[1] && waiting != exyron.StatusPending {
			c.broken("more than one job was claimed: another one is %q", waiting)
		}
		claim = *next
	}
	c.ok(c.store.Complete(c.ctx, claim, nil), "Complete under the claim that CompleteAndClaim returned")
}

func chainNoNext(c *check) {
	chainer := c.completeClaimer()
	claim := c.held()
	delayed := c.job()
	delayed.RunAt = time.Now().Add(time.Hour)
	c.add(delayed)
	next, err := chainer.CompleteAndClaim(c.ctx, claim, nil, c.queue)
	c.noNext(claim, next, err)

	claim = c.held()
	next, err = chainer.CompleteAndClaim(c.ctx, claim, nil, c.queue+" never used")
	c.noNext(claim, next, err)
}

func chainOtherQueue(c *check) {
	chainer := c.completeClaimer()
	claim := c.held()
	same, other := c.job(), c.job()
	other.Queue += " other"
	c.add(same, other)
	next, err := chainer.CompleteAndClaim(c.ctx, claim, nil, other.Queue)
	c.ok(err, "CompleteAndClaim")
	if next == nil || next.Job.ID != other.ID {
		c.stop("CompleteAndClaim did not return the job of the other queue")
	}
	if got := c.read(same.ID).Status; got != exyron.StatusPending {
		c.broken("the job in the queue of the completed one is %q", got)
	}
	c.ok(c.store.Complete(c.ctx, *next, nil), "Complete under the claim that CompleteAndClaim returned")
}

func chainRefused(c *check) {
	chainer := c.completeClaimer()
	claim, done := c.held(), c.held()
	c.ok(c.store.Complete(c.ctx, done, nil), "Complete")
	done.Job = c.read(done.Job.ID)
	waiting := c.job()
	c.add(waiting)
	next, err := chainer.CompleteAndClaim(c.ctx, exyron.Claim{Job: claim.Job, Token: claim.Token + "x"}, nil, c.queue)
	c.is(err, exyron.ErrClaimLost, "CompleteAndClaim under another token")
	c.keeps(claim.Job, waiting, next)
	next, err = chainer.CompleteAndClaim(c.ctx, done, nil, c.queue)
	c.is(err, exyron.ErrClaimLost, "CompleteAndClaim for a job that was completed before")
	c.keeps(done.Job, waiting, next)
	c.ok(c.store.Complete(c.ctx, claim, nil), "Complete under the right token")
}

func chainInvalidResult(c *check) {
	chainer := c.completeClaimer()
	claim, waiting := c.held(), c.job()
	c.add(waiting)
	for _, result := range []string{"{", "\"\xff\""} {
		next, err := chainer.CompleteAndClaim(c.ctx, claim, json.RawMessage(result), c.queue)
		c.is(err, exyron.ErrInvalidJob, "CompleteAndClaim with an invalid result")
		c.keeps(claim.Job, waiting, next)
	}
	c.ok(c.store.Complete(c.ctx, claim, nil), "Complete under the same claim")
}

func chainInvalidQueue(c *check) {
	chainer := c.completeClaimer()
	claim, waiting := c.held(), c.job()
	c.add(waiting)
	for _, name := range []string{"job", "lock"} {
		next, err := chainer.CompleteAndClaim(c.ctx, claim, nil, name)
		c.is(err, exyron.ErrInvalidQueue, "CompleteAndClaim from the queue "+name)
		c.keeps(claim.Job, waiting, next)
	}
	c.ok(c.store.Complete(c.ctx, claim, nil), "Complete under the same claim")
}

func chainPause(c *check) {
	chainer, pauser := c.completeClaimer(), c.pauser()
	claim, waiting := c.held(), c.job()
	c.add(waiting)
	_, err := pauser.Pause(c.ctx, c.queue)
	c.ok(err, "Pause")
	next, err := chainer.CompleteAndClaim(c.ctx, claim, nil, c.queue)
	c.noNext(claim, next, err)
	_, err = pauser.Resume(c.ctx, c.queue)
	c.ok(err, "Resume")
	if got := c.claimOne().Job.ID; got != waiting.ID {
		c.broken("after Resume, Claim returned the job %q, want %q", got, waiting.ID)
	}
}

func chainCutShort(c *check) {
	chainer := c.completeClaimer()
	jobs := c.jobs(30)
	c.add(jobs...)
	completed := map[string]bool{}
	var claim *exyron.Claim
	c.until("every job was completed, though calls were cut short", func() bool {
		if claim == nil {
			// The call before may have claimed a job without anybody knowing it.
			_, err := c.store.Recover(c.ctx, c.queue, 0)
			c.ok(err, "Recover")
			claims := c.claim(1)
			if len(claims) == 0 {
				c.stop("only %d of %d jobs were handed out", len(completed), len(jobs))
			}
			claim = &claims[0]
		}
		id := claim.Job.ID
		if completed[id] {
			c.stop("a job was handed out again after it was completed")
		}
		ctx, cancel := context.WithTimeout(c.ctx, time.Duration(rand.Int64N(int64(2*time.Millisecond)))) //nolint:gosec // Any time will do.
		next, err := chainer.CompleteAndClaim(ctx, *claim, nil, c.queue)
		cancel()
		if err != nil {
			if next != nil {
				c.broken("CompleteAndClaim returned the job %q with the error %v", next.Job.ID, err)
			}
			if err := c.store.Complete(c.ctx, *claim, nil); err != nil {
				c.is(err, exyron.ErrClaimLost, "Complete after a CompleteAndClaim that was cut short")
			}
		}
		if got := c.read(id).Status; got != exyron.StatusCompleted {
			c.stop("a job is %q after the calls to complete it", got)
		}
		completed[id] = true
		claim = next
		return len(completed) == len(jobs)
	})
}

func chainUnreadable(c *check) {
	chainer := c.completeClaimer()
	claim := c.held()
	jobs := c.jobs(2)
	c.add(jobs...)
	c.spoil(jobs[0])
	next, err := chainer.CompleteAndClaim(c.ctx, claim, nil, c.queue)
	c.ok(err, "CompleteAndClaim")
	if got := c.read(claim.Job.ID).Status; got != exyron.StatusCompleted {
		c.broken("the job is %q after CompleteAndClaim", got)
	}
	c.gaveUp(jobs[0])
	if next == nil { // It may have looked at one job only.
		claims := c.claim(1)
		if len(claims) != 1 {
			c.stop("the job after the one that cannot be read was not handed out")
		}
		next = &claims[0]
	}
	if next.Job.ID != jobs[1].ID {
		c.broken("the next job is %q, want %q", next.Job.ID, jobs[1].ID)
	}
}
