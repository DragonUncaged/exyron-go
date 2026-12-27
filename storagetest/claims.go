package storagetest

import (
	"errors"
	"slices"
	"sync"
	"time"

	exyron "github.com/DragonUncaged/exyron-go"
)

// claimPromises are about handing out jobs.
func claimPromises() []promise {
	return []promise{
		{"Claim/marks the job", "a claimed job is active, has a StartedAt and comes with a token", claimMarksJob},
		{"Claim/order", "the highest Priority goes first, and within one priority the job that arrived first", claimOrder},
		{"Claim/order in a millisecond", "jobs that were made in the same millisecond leave in the order in which they were added", claimOrderInMillisecond},
		{"Claim/limit", "Claim returns up to limit jobs, and none for a limit below 1", claimLimit},
		{"Claim/one queue", "Claim takes jobs only from the queue it is asked for", claimOneQueue},
		{"Claim/one caller", "a job goes to one caller only", claimOneCaller},
		{"Claim/new token", "a token is new for each claim", claimNewToken},
		{"Claim/copies", "what the caller does with a claimed job does not reach the store", claimCopies},
		{"Claim/invalid queue", "no queue can be named job or lock", claimInvalidQueue},
		{"Claim/unreadable job", "a job that cannot be read goes to the dead letters, and the others are handed out", claimUnreadable},
	}
}

func claimMarksJob(c *check) {
	job := c.fullJob()
	c.add(job)
	before := time.Now().Truncate(time.Millisecond)
	claim := c.claimOne()
	if claim.Token == "" {
		c.broken("the claim has no token")
	}
	if at := claim.Job.StartedAt; at.Before(before) || at.After(time.Now()) {
		c.broken("StartedAt is %v, but the job was claimed after %v", at, before)
	}
	want := *job
	want.Status, want.StartedAt = exyron.StatusActive, claim.Job.StartedAt
	if diff := differences(claim.Job, &want); diff != "" {
		c.broken("the claimed job differs from the one that was added in more than Status and StartedAt:\n%s", diff)
	}
	if diff := differences(c.read(job.ID), claim.Job); diff != "" {
		c.broken("the job in the store differs from the one in the claim:\n%s", diff)
	}
}

func claimOrder(c *check) {
	jobs := c.jobs(12)
	for i, priority := range []float64{0, 5, 0, -1, 5, 0, -1, 10, 0, 5, 0, -20} {
		jobs[i].Priority = priority
	}
	// Some in one call, and some in a call of their own.
	c.add(jobs[:7]...)
	for _, job := range jobs[7:] {
		c.add(job)
	}
	want := slices.Clone(jobs)
	slices.SortStableFunc(want, func(a, b *exyron.Job) int { return int(b.Priority - a.Priority) })

	// Some in one call here too.
	got := slices.Concat(c.claim(1), c.claim(5), c.claim(1), c.claim(20))
	if !slices.Equal(ids(got), idsOf(want...)) {
		order := func(list []string) (places []int) {
			for _, id := range list {
				places = append(places, slices.Index(idsOf(jobs...), id))
			}
			return places
		}
		c.broken("the jobs came out in the order %v, want %v; the numbers say in which order they were added", order(ids(got)), order(idsOf(want...)))
	}
}

func claimOrderInMillisecond(c *check) {
	jobs := c.jobs(12)
	for _, job := range jobs {
		job.CreatedAt = jobs[0].CreatedAt
	}
	c.add(jobs[:7]...)
	for _, job := range jobs[7:] {
		c.add(job)
	}
	if got, want := ids(slices.Concat(c.claim(3), c.claim(20))), idsOf(jobs...); !slices.Equal(got, want) {
		c.broken("the jobs came out in the order %q, want %q", got, want)
	}
}

func claimLimit(c *check) {
	c.add(c.jobs(5)...)
	for _, limit := range []int{0, -1} {
		if claims := c.claim(limit); len(claims) != 0 {
			c.broken("Claim with a limit of %d returned %d jobs", limit, len(claims))
		}
	}
	for _, step := range []struct{ limit, want int }{{2, 2}, {1, 1}, {10, 2}, {10, 0}} {
		if claims := c.claim(step.limit); len(claims) != step.want {
			c.stop("Claim with a limit of %d returned %d jobs, want %d", step.limit, len(claims), step.want)
		}
	}
}

func claimOneQueue(c *check) {
	names := []string{c.queue, c.queue + ":eu", c.queue + " 队列", c.queue + "*"}
	jobs := map[string]*exyron.Job{}
	for _, name := range names {
		jobs[name] = c.job()
		jobs[name].Queue = name
		c.add(jobs[name])
	}
	for _, name := range names {
		claims, err := c.store.Claim(c.ctx, name, 10)
		c.ok(err, "Claim")
		if !slices.Equal(ids(claims), []string{jobs[name].ID}) {
			c.broken("Claim from %q returned %d jobs, want the one that was added to it", name, len(claims))
		}
	}
	if claims, err := c.store.Claim(c.ctx, c.queue+" never used", 1); err != nil || len(claims) > 0 {
		c.broken("Claim from a queue without jobs returned %d jobs and the error %v", len(claims), err)
	}
}

func claimOneCaller(c *check) {
	const count, callers = 200, 8
	jobs := c.jobs(count)
	c.add(jobs...)

	var (
		mu     sync.Mutex
		times  = map[string]int{}
		tokens = map[string]bool{}
		failed error
		all    sync.WaitGroup
	)
	limit := time.Now().Add(c.patience)
	for caller := range callers {
		all.Go(func() {
			for time.Now().Before(limit) {
				claims, err := c.store.Claim(c.ctx, c.queue, 1+caller%3)
				for _, claim := range claims {
					err = errors.Join(err, c.store.Complete(c.ctx, claim, nil))
				}
				mu.Lock()
				failed = errors.Join(failed, err)
				for _, claim := range claims {
					times[claim.Job.ID]++
					tokens[claim.Token] = true
				}
				finished := len(times) == count || failed != nil
				mu.Unlock()
				if finished {
					return
				}
			}
		})
	}
	all.Wait()
	c.ok(failed, "Claim or Complete")
	for _, job := range jobs {
		if n := times[job.ID]; n != 1 {
			c.stop("%d callers claimed from one queue at once, and a job was handed out %d times", callers, n)
		}
	}
	if len(tokens) != count {
		c.broken("%d claims have only %d tokens", count, len(tokens))
	}
}

func claimNewToken(c *check) {
	tokens := map[string]bool{}
	c.add(c.job())
	for range 5 {
		claim := c.claimOne()
		if tokens[claim.Token] {
			c.broken("the token %q came a second time", claim.Token)
		}
		tokens[claim.Token] = true
		_, err := c.store.Release(c.ctx, []exyron.Claim{claim}, false)
		c.ok(err, "Release")
	}
}

func claimCopies(c *check) {
	job := c.fullJob()
	c.add(job)
	claim := c.claimOne()
	before := c.read(job.ID)
	scribble(claim.Job)
	if diff := differences(c.read(job.ID), before); diff != "" {
		c.broken("after the caller changed the claimed job, the store has another one:\n%s", diff)
	}
}

func claimInvalidQueue(c *check) {
	for _, name := range []string{"job", "lock"} {
		_, err := c.store.Claim(c.ctx, name, 1)
		c.is(err, exyron.ErrInvalidQueue, "Claim from the queue "+name)
		_, err = c.store.Recover(c.ctx, name, time.Hour)
		c.is(err, exyron.ErrInvalidQueue, "Recover for the queue "+name)
		if pauser, ok := c.store.(exyron.Pauser); ok {
			_, err := pauser.Pause(c.ctx, name)
			c.is(err, exyron.ErrInvalidQueue, "Pause of the queue "+name)
		}
		if waiter, ok := c.store.(exyron.Waiter); ok {
			_, err := waiter.ClaimWait(c.ctx, name, 1)
			c.is(err, exyron.ErrInvalidQueue, "ClaimWait from the queue "+name)
		}
	}
}

func claimUnreadable(c *check) {
	jobs := c.jobs(4)
	c.add(jobs...)
	c.spoil(jobs[0], jobs[2])
	// A claim may return fewer jobs than there are when it meets such a job.
	var got []string
	for range jobs {
		got = append(got, ids(c.claim(len(jobs)))...)
	}
	if want := idsOf(jobs[1], jobs[3]); !slices.Equal(got, want) {
		c.broken("Claim returned the jobs %q, want those that can be read, %q", got, want)
	}
	c.gaveUp(jobs[0], jobs[2])
}

// spoil makes jobs unreadable. It skips the test if the store cannot do that.
func (c *check) spoil(jobs ...*exyron.Job) {
	c.Helper()
	spoiler, ok := c.store.(Spoiler)
	if !ok {
		c.Skip("skipped: this store is not a storagetest.Spoiler")
	}
	for _, job := range jobs {
		c.ok(spoiler.Spoil(c.ctx, job.ID), "Spoil")
	}
}

// gaveUp checks that jobs which cannot be read are dead, with a reason.
func (c *check) gaveUp(jobs ...*exyron.Job) {
	c.Helper()
	for _, job := range jobs {
		got := c.read(job.ID)
		if got.Status != exyron.StatusDead || got.Error == nil || got.Error.Message == "" || got.Error.Retryable {
			c.broken("the job that cannot be read is %q with the error %s, want a dead job with the reason", got.Status, show(got.Error))
		}
	}
}
