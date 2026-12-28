package storagetest

import (
	"context"
	"errors"
	"math/rand/v2"
	"slices"
	"time"

	exyron "github.com/DragonUncaged/exyron-go"
)

// callPromises are about what holds for every method.
func callPromises() []promise {
	return []promise{
		{"Context/over before the call", "a call whose context is over returns the error of the context and changes nothing", contextOver},
		{"Context/ends during a call", "a call that was cut short changes a job as a whole or not at all, and loses none", contextEnds},
		{"Close/ends the store", "every call after Close returns ErrStoreClosed, and closing again does nothing", closeEndsStore},
	}
}

// call is one use of a method.
type call struct {
	name string
	do   func(context.Context) error
}

// calls returns a use of each method that the store has. All of them would change something, if
// the store lets them: they add the job, claim from the queue, and use the claim.
func (c *check) calls(job *exyron.Job, claim exyron.Claim) []call {
	one := []exyron.Claim{claim}
	list := []call{
		{"Enqueue", func(ctx context.Context) error { return c.store.Enqueue(ctx, job) }},
		{"Claim", func(ctx context.Context) error { _, err := c.store.Claim(ctx, c.queue, 1); return err }},
		{"Complete", func(ctx context.Context) error { return c.store.Complete(ctx, claim, nil) }},
		{"Fail", func(ctx context.Context) error {
			return c.store.Fail(ctx, claim, exyron.Failure{Status: exyron.StatusPending})
		}},
		{"Release", func(ctx context.Context) error { _, err := c.store.Release(ctx, one, true); return err }},
		{"Confirm", func(ctx context.Context) error { _, err := c.store.Confirm(ctx, one); return err }},
		{"Recover", func(ctx context.Context) error { _, err := c.store.Recover(ctx, c.queue, 0); return err }},
		{"Promote", func(ctx context.Context) error { _, _, err := c.store.Promote(ctx, 1); return err }},
		{"Job", func(ctx context.Context) error { _, err := c.store.Job(ctx, claim.Job.ID); return err }},
	}
	if pauser, ok := c.store.(exyron.Pauser); ok {
		list = append(list,
			call{"Resume", func(ctx context.Context) error { _, err := pauser.Resume(ctx, c.queue+" paused"); return err }},
			call{"Pause", func(ctx context.Context) error { _, err := pauser.Pause(ctx, c.queue); return err }},
			call{"Paused", func(ctx context.Context) error { _, err := pauser.Paused(ctx, c.queue); return err }})
	}
	if waiter, ok := c.store.(exyron.Waiter); ok {
		list = append(list, call{"ClaimWait", func(ctx context.Context) error {
			_, err := waiter.ClaimWait(ctx, c.queue, 1)
			return err
		}})
	}
	if chainer, ok := c.store.(exyron.CompleteClaimer); ok {
		list = append(list, call{"CompleteAndClaim", func(ctx context.Context) error {
			_, err := chainer.CompleteAndClaim(ctx, claim, nil, c.queue)
			return err
		}})
	}
	if waiter, ok := c.store.(exyron.JobWaiter); ok {
		list = append(list, call{"JobWait", func(ctx context.Context) error {
			_, err := waiter.JobWait(ctx, claim.Job.ID)
			return err
		}})
	}
	return list
}

func contextOver(c *check) {
	claim := c.held()
	waiting, added := c.job(), c.job()
	c.add(waiting)
	pauser, pauses := c.store.(exyron.Pauser)
	if pauses {
		_, err := pauser.Pause(c.ctx, c.queue+" paused")
		c.ok(err, "Pause")
	}

	canceled, cancel := context.WithCancel(c.ctx)
	cancel()
	expired, cancel := context.WithDeadline(c.ctx, time.Now().Add(-time.Second))
	defer cancel()
	for _, over := range []context.Context{canceled, expired} {
		for _, call := range c.calls(added, claim) {
			c.is(call.do(over), over.Err(), call.name)
		}
	}

	if _, err := c.store.Job(c.ctx, added.ID); !errors.Is(err, exyron.ErrJobNotFound) {
		c.broken("Enqueue added its job: Job returned the error %v", err)
	}
	if diff := differences(c.read(claim.Job.ID), claim.Job); diff != "" {
		c.broken("the claimed job was changed:\n%s", diff)
	}
	if got := c.read(waiting.ID).Status; got != exyron.StatusPending {
		c.broken("the job that waited is %q", got)
	}
	if pauses {
		for queue, want := range map[string]bool{c.queue: false, c.queue + " paused": true} {
			if got, err := pauser.Paused(c.ctx, queue); err != nil || got != want {
				c.broken("Paused returned %t and the error %v, want %t as before", got, err, want)
			}
		}
	}
	c.ok(c.store.Complete(c.ctx, claim, nil), "Complete under the claim that was used")
}

func contextEnds(c *check) {
	// How long a call takes differs between stores, so the time to cut it short is a guess.
	cut := func(do func(context.Context) error) error {
		ctx, cancel := context.WithTimeout(c.ctx, time.Duration(rand.Int64N(int64(2*time.Millisecond)))) //nolint:gosec // Any time will do.
		defer cancel()
		return do(ctx)
	}
	jobs := c.jobs(40)
	for pair := range slices.Chunk(jobs, 2) {
		if err := cut(func(ctx context.Context) error { return c.store.Enqueue(ctx, pair...) }); err == nil {
			continue
		}
		// Adding again adds what is missing and refuses what is there.
		for _, job := range pair {
			if err := c.store.Enqueue(c.ctx, job); err != nil {
				c.is(err, exyron.ErrJobExists, "Enqueue after one that was cut short")
			}
		}
	}

	completed := map[string]bool{}
	const cutRounds = 6
	round := 0
	c.until("every job was completed, though calls were cut short", func() bool {
		attempt := func(do func(context.Context) error) error { return do(c.ctx) }
		if round < cutRounds {
			attempt = cut
		}
		round++
		var claims []exyron.Claim
		err := attempt(func(ctx context.Context) (err error) {
			claims, err = c.store.Claim(ctx, c.queue, 7)
			return err
		})
		if err != nil {
			// Someone may have claimed them without knowing it.
			_, err := c.store.Recover(c.ctx, c.queue, 0)
			c.ok(err, "Recover")
		}
		for _, claim := range claims {
			if err := attempt(func(ctx context.Context) error { return c.store.Complete(ctx, claim, nil) }); err != nil {
				if err := c.store.Complete(c.ctx, claim, nil); err != nil {
					c.is(err, exyron.ErrClaimLost, "Complete after one that was cut short")
				}
			}
			if completed[claim.Job.ID] {
				c.stop("a job was handed out again after it was completed")
			}
			if got := c.read(claim.Job.ID).Status; got != exyron.StatusCompleted {
				c.stop("a job is %q after two calls to complete it", got)
			}
			completed[claim.Job.ID] = true
		}
		return len(completed) == len(jobs)
	})
}

func closeEndsStore(c *check) {
	claim := c.held()
	c.ok(c.store.Close(), "Close")
	for _, call := range c.calls(c.job(), claim) {
		c.is(call.do(c.ctx), exyron.ErrStoreClosed, call.name+" after Close")
	}
	c.ok(c.store.Close(), "a second Close")
}
