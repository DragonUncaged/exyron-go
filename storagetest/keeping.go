package storagetest

import (
	"slices"
	"time"

	exyron "github.com/DragonUncaged/exyron-go"
)

// keeperPromises are about confirming, recovering and promoting.
func keeperPromises() []promise {
	return []promise{
		{"Confirm/names lost jobs", "Confirm returns the jobs that the caller no longer has, and only those", confirmNamesLost},
		{"Recover/puts back", "Recover puts back the unconfirmed jobs of a queue at the place they had, without counting an attempt", recoverPutsBack},
		{"Recover/one queue", "Recover leaves the jobs of other queues alone, and those that are not active", recoverOneQueue},
		{"Recover/confirmed jobs", "a job is recovered only if its claim was neither made nor confirmed for the given time", recoverUnconfirmed},
		{"Promote/not before it is due", "a job is not handed out before its RunAt, and can be claimed after it once Promote was called", promoteWhenDue},
		{"Promote/earliest first", "Promote moves up to limit jobs, those that were due first before the others", promoteEarliest},
		{"Promote/next", "Promote returns when the next job is due", promoteNext},
		{"Promote/unreadable job", "a delayed job that cannot be read does not stop the promotion of others", promoteUnreadable},
	}
}

func confirmNamesLost(c *check) {
	kept, done := c.held(), c.held()
	c.ok(c.store.Complete(c.ctx, done, nil), "Complete")
	for range 2 {
		lost, err := c.store.Confirm(c.ctx, []exyron.Claim{done, kept})
		c.ok(err, "Confirm")
		if !slices.Equal(lost, []string{done.Job.ID}) {
			c.broken("Confirm returned the ids %q, want the one of the job that is completed, %q", lost, done.Job.ID)
		}
	}
	if diff := differences(c.read(kept.Job.ID), kept.Job); diff != "" {
		c.broken("Confirm changed the job:\n%s", diff)
	}
	if lost, err := c.store.Confirm(c.ctx, nil); err != nil || len(lost) > 0 {
		c.broken("Confirm without claims returned the ids %q and the error %v", lost, err)
	}
}

func recoverPutsBack(c *check) {
	jobs := c.jobs(5)
	jobs[1].Priority = 3
	c.add(jobs[:3]...)
	claims := c.claim(2) // 1 and 0
	c.add(jobs[3:]...)
	recovered, err := c.store.Recover(c.ctx, c.queue, 0)
	c.ok(err, "Recover")
	if want := ids(claims); !sameIDs(recovered, want) {
		c.stop("Recover returned the ids %q, want those of the active jobs, %q", recovered, want)
	}
	for _, claim := range claims {
		want := *claim.Job
		want.Status, want.StartedAt = exyron.StatusPending, time.Time{}
		if diff := differences(c.read(claim.Job.ID), &want); diff != "" {
			c.broken("a job is not as it was before the claim:\n%s", diff)
		}
	}
	if recovered, err := c.store.Recover(c.ctx, c.queue, 0); err != nil || len(recovered) > 0 {
		c.broken("a second Recover returned the ids %q and the error %v", recovered, err)
	}
	if got, want := ids(c.claim(10)), idsOf(jobs[1], jobs[0], jobs[2], jobs[3], jobs[4]); !slices.Equal(got, want) {
		c.broken("after that the jobs came out in the order %q, want %q", got, want)
	}
}

func recoverOneQueue(c *check) {
	done, active := c.held(), c.held()
	c.ok(c.store.Complete(c.ctx, done, nil), "Complete")
	c.add(c.job())
	recovered, err := c.store.Recover(c.ctx, c.queue+" other", 0)
	c.ok(err, "Recover")
	if len(recovered) > 0 {
		c.broken("Recover for a queue without jobs returned the ids %q", recovered)
	}
	if got := c.read(active.Job.ID).Status; got != exyron.StatusActive {
		c.broken("Recover for another queue made an active job %q", got)
	}
	recovered, err = c.store.Recover(c.ctx, c.queue, 0)
	c.ok(err, "Recover")
	if !slices.Equal(recovered, []string{active.Job.ID}) {
		c.broken("Recover returned the ids %q, want only the active job of the queue, %q", recovered, active.Job.ID)
	}
	if got := c.read(done.Job.ID).Status; got != exyron.StatusCompleted {
		c.broken("Recover made a completed job %q", got)
	}
}

func recoverUnconfirmed(c *check) {
	// On a busy machine a claim can get old while the test gets to the next step. Such a
	// round proves nothing, and another one has to.
	const old = time.Second
	for round := time.Now(); time.Since(round) < 2*c.patience; {
		start := time.Now()
		gone, confirmed := c.held(), c.held()
		recovered, err := c.store.Recover(c.ctx, c.queue, old)
		c.ok(err, "Recover")
		if time.Since(start) >= old {
			c.recoverAll()
			continue
		}
		if len(recovered) > 0 {
			c.stop("Recover took back a job %v after its claim, but was asked for those of %v", time.Since(start), old)
		}

		time.Sleep(old + 100*time.Millisecond)
		start = time.Now()
		_, err = c.store.Confirm(c.ctx, []exyron.Claim{confirmed})
		c.ok(err, "Confirm")
		fresh := c.held()
		recovered, err = c.store.Recover(c.ctx, c.queue, old)
		c.ok(err, "Recover")
		if time.Since(start) >= old {
			c.recoverAll()
			continue
		}
		if !slices.Equal(recovered, []string{gone.Job.ID}) {
			c.broken("of three claims one is new, one was confirmed and %q is old; Recover returned the ids %q", gone.Job.ID, recovered)
		}
		for _, claim := range []exyron.Claim{confirmed, fresh} {
			c.ok(c.store.Complete(c.ctx, claim, nil), "Complete of a claim that was not recovered")
		}
		return
	}
	c.Skip("skipped: this machine is too busy to measure how old a claim is")
}

// recoverAll empties the queue.
func (c *check) recoverAll() {
	c.Helper()
	_, err := c.store.Recover(c.ctx, c.queue, 0)
	c.ok(err, "Recover")
	for claims := c.claim(100); len(claims) > 0; claims = c.claim(100) {
		for _, claim := range claims {
			c.ok(c.store.Complete(c.ctx, claim, nil), "Complete")
		}
	}
}

func promoteWhenDue(c *check) {
	job := c.fullJob()
	job.RunAt = time.Now().Add(300 * time.Millisecond)
	c.add(job)
	claim := c.promoteAndClaim()
	if early := time.Until(job.RunAt); early > 0 {
		c.broken("the job was handed out %v before its RunAt", early)
	}
	want := *job
	want.Status, want.StartedAt = exyron.StatusActive, claim.Job.StartedAt
	want.RunAt = claim.Job.RunAt
	if diff := differences(claim.Job, &want); diff != "" {
		c.broken("the job is not the one that was added:\n%s", diff)
	}
	if off := claim.Job.RunAt.Sub(job.RunAt); off < 0 || off >= time.Millisecond {
		c.broken("the job had the RunAt %v and has %v", job.RunAt, claim.Job.RunAt)
	}
}

func promoteEarliest(c *check) {
	// Another check, or another program, can promote these jobs too. So this looks only at what
	// no such call can explain: a job that is ready while one that was due before it is not.
	const count = 6
	jobs := c.jobs(count)
	due := time.Now().Add(200 * time.Millisecond)
	for i, job := range jobs {
		job.RunAt = due.Add(time.Duration(count-i) * 5 * time.Millisecond) // the last one is due first
	}
	c.add(jobs...)
	time.Sleep(time.Until(due.Add(50 * time.Millisecond)))

	if promoted, _, err := c.store.Promote(c.ctx, 0); err != nil || promoted != 0 {
		c.broken("Promote with a limit of 0 moved %d jobs and returned the error %v", promoted, err)
	}
	c.until("all jobs that are due were promoted", func() bool {
		promoted, _, err := c.store.Promote(c.ctx, 1)
		c.ok(err, "Promote")
		if promoted > 1 {
			c.stop("Promote with a limit of 1 moved %d jobs", promoted)
		}
		// Read the one that is due later first: if it is ready, the other one was before.
		ready := 0
		for i, job := range jobs {
			if c.read(job.ID).Status != exyron.StatusPending {
				continue
			}
			ready++
			if i+1 < count && c.read(jobs[i+1].ID).Status == exyron.StatusScheduled {
				c.stop("a job was promoted before one that was due 5ms earlier")
			}
		}
		return ready == count
	})
}

func promoteNext(c *check) {
	later := c.job()
	later.RunAt = time.Now().Add(time.Hour)
	c.add(later)
	c.nextBy(later.RunAt, "a job that was added")

	claim := c.held()
	c.again(claim, 30*time.Minute)
	c.nextBy(time.Now().Add(30*time.Minute), "a job that waits for another run")

	// A worker sleeps until then, so a time that has passed while nothing is due keeps it busy.
	c.until("a time from Promote that is still to come, though no job is due", func() bool {
		_, next, err := c.store.Promote(c.ctx, 1000)
		c.ok(err, "Promote")
		return next.After(time.Now())
	})
}

// nextBy checks that Promote names a time that is not after the one at which a job is due.
// Jobs of others may be due sooner.
func (c *check) nextBy(due time.Time, what string) {
	c.Helper()
	_, next, err := c.store.Promote(c.ctx, 1000)
	c.ok(err, "Promote")
	if next.IsZero() || next.After(due.Add(time.Millisecond)) {
		c.broken("the next time is %v, but %s is due at %v", next, what, due)
	}
}

func promoteUnreadable(c *check) {
	jobs := c.jobs(2)
	for i, job := range jobs {
		job.RunAt = time.Now().Add(time.Duration(50+i) * time.Millisecond)
	}
	c.add(jobs...)
	c.spoil(jobs[0])
	if got := c.promoteAndClaim(); got.Job.ID != jobs[1].ID {
		c.broken("the job %q was handed out, want %q", got.Job.ID, jobs[1].ID)
	}
	c.gaveUp(jobs[0])
}
