package storagetest

import (
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	exyron "github.com/DragonUncaged/exyron-go"
	"github.com/DragonUncaged/exyron-go/internal/ulid"
)

// outcomePromises are about ending a claim.
func outcomePromises() []promise {
	list := []promise{
		{"Complete/stores the result", "Complete stores the outcome and the result, whatever JSON that is", completeStores},
		{"Complete/without a result", "a completion without a result leaves the one that the job had", completeWithoutResult},
		{"Complete/refuses invalid results", "Complete refuses a result that is not JSON in UTF-8 and leaves the claim intact", completeInvalidResult},
		{"Fail/another run at once", "a failed job gets another run at once if there is no delay, and keeps the reason", failAtOnce},
		{"Fail/another run later", "another run waits for the delay and is not handed out before", failLater},
		{"Fail/fractional delay", "another run is not due before the delay is over, also if that is no whole number of milliseconds", failFractionalDelay},
		{"Fail/without another run", "a job that failed for good is dead or failed, keeps the reason and is not handed out", failForGood},
		{"Fail/reason", "another run without a reason keeps the last one, and a job that is given up without one has none", failReason},
		{"Fail/any text", "a failure is stored whatever text its reason has", failAnyText},
		{"Fail/invalid status", "Fail refuses a status that it does not allow, and the claim goes on", failInvalidStatus},
		{"Release/place", "a released job goes back to the place it had, without counting an attempt", releasePlace},
		{"Release/counts an attempt", "Release counts an attempt if it is asked to", releaseCounts},
		{"Release/only held jobs", "Release puts back only the jobs that the caller has, and says which", releaseOnlyHeld},
		{"Token/wrong", "a claim under another token is refused, and changes nothing", wrongToken},
		{"Token/unknown job", "a claim on a job that is not in the store is refused, and creates none", unknownJob},
		{"Token/wrong queue", "a claim that names another queue than the one its job is in is not held: Confirm returns its job as lost, Release leaves it, and nothing changes in either queue", wrongQueue},
		{"Token/one outcome", "only one of several calls that end a claim at once succeeds", oneOutcome},
	}
	for _, end := range []struct {
		name string
		end  func(*check, exyron.Claim) error
	}{
		{"was completed", func(c *check, claim exyron.Claim) error { return c.store.Complete(c.ctx, claim, nil) }},
		{"waits for another run", func(c *check, claim exyron.Claim) error {
			return c.store.Fail(c.ctx, claim, exyron.Failure{Status: exyron.StatusPending, Delay: time.Hour})
		}},
		{"is ready for another run", func(c *check, claim exyron.Claim) error {
			return c.store.Fail(c.ctx, claim, exyron.Failure{Status: exyron.StatusPending})
		}},
		{"is dead", func(c *check, claim exyron.Claim) error {
			return c.store.Fail(c.ctx, claim, exyron.Failure{Status: exyron.StatusDead})
		}},
		{"failed", func(c *check, claim exyron.Claim) error {
			return c.store.Fail(c.ctx, claim, exyron.Failure{Status: exyron.StatusFailed})
		}},
		{"was released", func(c *check, claim exyron.Claim) error {
			_, err := c.store.Release(c.ctx, []exyron.Claim{claim}, false)
			return err
		}},
		{"was recovered", func(c *check, _ exyron.Claim) error {
			_, err := c.store.Recover(c.ctx, c.queue, 0)
			return err
		}},
	} {
		list = append(list, promise{
			"Token/of a job that " + end.name,
			"a claim that has ended is refused, also when someone else has the job by now, and changes nothing",
			func(c *check) {
				old := c.held()
				c.ok(end.end(c, old), "the call after which the job "+end.name)
				c.refused(old)
				for _, claim := range c.claim(1) { // if the job can be claimed again
					c.refused(old)
					c.ok(c.store.Complete(c.ctx, claim, nil), "Complete under the new token")
				}
			},
		})
	}
	return list
}

// refused checks that every use of a claim that is not good is refused and changes nothing.
func (c *check) refused(claim exyron.Claim) {
	c.Helper()
	id := claim.Job.ID
	before := c.read(id)
	c.is(c.store.Complete(c.ctx, claim, json.RawMessage(`"late"`)), exyron.ErrClaimLost, "Complete")
	for _, status := range []exyron.Status{exyron.StatusPending, exyron.StatusDead, exyron.StatusFailed} {
		failure := exyron.Failure{Status: status, Err: errors.New("late")}
		c.is(c.store.Fail(c.ctx, claim, failure), exyron.ErrClaimLost, "Fail with the status "+string(status))
	}
	if released, err := c.store.Release(c.ctx, []exyron.Claim{claim}, true); err != nil || len(released) > 0 {
		c.broken("Release returned the ids %q and the error %v, want none", released, err)
	}
	if lost, err := c.store.Confirm(c.ctx, []exyron.Claim{claim}); err != nil || !slices.Equal(lost, []string{id}) {
		c.broken("Confirm returned the ids %q and the error %v, want the id of the job that is lost", lost, err)
	}
	if diff := differences(c.read(id), before); diff != "" {
		c.broken("the refused calls changed the job:\n%s", diff)
	}
}

func completeStores(c *check) {
	for _, result := range []string{`{"sent":true,"to":["x"]}`, `"text"`, `""`, `0`, `false`, `null`, `"odd \u0000 text 队列"`} {
		claim := c.held()
		before := time.Now().Truncate(time.Millisecond)
		given := json.RawMessage(result)
		c.ok(c.store.Complete(c.ctx, claim, given), "Complete")
		copy(given, "xxxxxxxx") // The result belongs to the caller again.

		got, want := c.read(claim.Job.ID), *claim.Job
		if at := got.CompletedAt; at.Before(before) || at.After(time.Now()) {
			c.broken("CompletedAt is %v, but the job was completed after %v", at, before)
		}
		want.Status, want.CompletedAt, want.Result = exyron.StatusCompleted, got.CompletedAt, json.RawMessage(result)
		if diff := differences(got, &want); diff != "" {
			c.broken("the job is not the one that was claimed with its result:\n%s", diff)
		}
	}
	if claims := c.claim(20); len(claims) > 0 {
		c.broken("%d jobs were handed out again after they were completed", len(claims))
	}
}

func completeWithoutResult(c *check) {
	for name, result := range map[string]json.RawMessage{"nil": nil, "empty": {}} {
		none, some := c.job(), c.job()
		some.Result = json.RawMessage(`{"part":1}`)
		for _, job := range []*exyron.Job{none, some} {
			c.add(job)
			c.ok(c.store.Complete(c.ctx, c.claimOne(), result), "Complete")
			if got := show(c.read(job.ID).Result); got != show(job.Result) {
				c.broken("after a completion with a result that is %s, the result is %s, want %s", name, got, show(job.Result))
			}
		}
	}
}

func completeInvalidResult(c *check) {
	for _, result := range []string{"{", "\"\xff\""} {
		claim := c.held()
		c.is(c.store.Complete(c.ctx, claim, json.RawMessage(result)), exyron.ErrInvalidJob, "Complete with an invalid result")
		if diff := differences(c.read(claim.Job.ID), claim.Job); diff != "" {
			c.broken("the refused result changed the job:\n%s", diff)
		}
		valid := json.RawMessage(`{"ok":true}`)
		c.ok(c.store.Complete(c.ctx, claim, valid), "Complete with a valid result under the same claim")
		got := c.read(claim.Job.ID)
		if got.Status != exyron.StatusCompleted || show(got.Result) != show(valid) {
			c.broken("the retried completion stored status %q and result %s", got.Status, show(got.Result))
		}
	}
}

func failAtOnce(c *check) {
	job := c.job()
	job.RunAt = time.Now().Add(-time.Hour)
	c.add(job)
	claim := c.claimOne()
	c.ok(c.store.Fail(c.ctx, claim, exyron.Failure{Status: exyron.StatusPending, Err: errors.New("card declined")}), "Fail")

	want := *claim.Job
	want.Status, want.Attempt, want.RunAt = exyron.StatusPending, 2, time.Time{}
	want.Error = &exyron.JobError{Message: "card declined", Retryable: true}
	if diff := differences(c.read(job.ID), &want); diff != "" {
		c.broken("the job is not the one that was claimed, pending for its next run:\n%s", diff)
	}
	if again := c.claimOne(); again.Job.Attempt != 2 || again.Job.Error == nil {
		c.broken("the next run is attempt %d with the error %s", again.Job.Attempt, show(again.Job.Error))
	}
}

func failLater(c *check) {
	const delay = 300 * time.Millisecond
	claim := c.held()
	before := time.Now()
	failure := exyron.Failure{Status: exyron.StatusPending, Delay: delay, Err: errors.New("card declined")}
	c.ok(c.store.Fail(c.ctx, claim, failure), "Fail")
	after := time.Now()

	got, want := c.read(claim.Job.ID), *claim.Job
	if got.RunAt.Before(before.Add(delay)) || got.RunAt.After(after.Add(delay+time.Millisecond)) {
		c.broken("the next run is due at %v, want %v after %v", got.RunAt, delay, before)
	}
	want.Status, want.Attempt, want.RunAt = exyron.StatusPending, 2, got.RunAt
	want.Error = &exyron.JobError{Message: "card declined", Retryable: true}
	if diff := differences(got, &want); diff != "" {
		c.broken("the job is not the one that was claimed, pending for its next run:\n%s", diff)
	}
	if again := c.promoteAndClaim(); time.Now().Before(before.Add(delay)) {
		c.broken("the job was handed out %v after it failed, want %v at least", time.Since(before), delay)
	} else if again.Job.Attempt != 2 {
		c.broken("the next run is attempt %d", again.Job.Attempt)
	}
}

func failFractionalDelay(c *check) {
	delays := []time.Duration{
		900 * time.Microsecond, 1300 * time.Microsecond, 2900 * time.Microsecond, 5700 * time.Microsecond,
	}
	const rounds = 5
	// All are claimed first, since a job is soon ready again and would be claimed twice.
	c.add(c.jobs(rounds * len(delays))...)
	for i, claim := range c.claim(rounds * len(delays)) {
		// A store that cuts the delay and rounds the time up is too early only in a part of
		// each millisecond. Pauses that grow spread the calls over it.
		time.Sleep(time.Duration(i) * 70 * time.Microsecond)
		delay := delays[i%len(delays)]
		earliest := time.Now().Add(delay)
		c.again(claim, delay)
		if got := c.read(claim.Job.ID).RunAt; got.Before(earliest) {
			c.broken("after a delay of %v the next run is due at %v, want %v or later", delay, got, earliest)
		}
	}
}

func failForGood(c *check) {
	for _, status := range []exyron.Status{exyron.StatusDead, exyron.StatusFailed} {
		claim := c.held()
		// A delay does not matter here.
		failure := exyron.Failure{Status: status, Delay: time.Millisecond, Err: errors.New("no such address")}
		c.ok(c.store.Fail(c.ctx, claim, failure), "Fail")
		want := *claim.Job
		want.Status, want.Error = status, &exyron.JobError{Message: "no such address"}
		if diff := differences(c.read(claim.Job.ID), &want); diff != "" {
			c.broken("the job is not the one that was claimed, given up:\n%s", diff)
		}
	}
	time.Sleep(5 * time.Millisecond)
	_, _, err := c.store.Promote(c.ctx, 100)
	c.ok(err, "Promote")
	if claims := c.claim(20); len(claims) > 0 {
		c.broken("%d jobs were handed out again", len(claims))
	}
}

func failReason(c *check) {
	claim := c.held()
	for _, step := range []struct {
		reason error
		want   string
	}{
		{errors.New("first"), "first"},
		{nil, "first"},
		{errors.New(""), ""},
		{errors.New("second"), "second"},
	} {
		c.ok(c.store.Fail(c.ctx, claim, exyron.Failure{Status: exyron.StatusPending, Err: step.reason}), "Fail")
		if claim = c.claimOne(); claim.Job.Error == nil || claim.Job.Error.Message != step.want {
			c.stop("after a failure with the reason %v, the error is %s, want %q", step.reason, show(claim.Job.Error), step.want)
		}
	}
	c.ok(c.store.Fail(c.ctx, claim, exyron.Failure{Status: exyron.StatusDead}), "Fail")
	if got := c.read(claim.Job.ID).Error; got != nil {
		c.broken("a job that is dead without a reason has the error %s", show(got))
	}
}

func failAnyText(c *check) {
	for _, status := range []exyron.Status{exyron.StatusPending, exyron.StatusDead} {
		claim := c.held()
		reason := errors.New("said \x00 and \"\\ 队列 <b>, then \xff end")
		c.ok(c.store.Fail(c.ctx, claim, exyron.Failure{Status: status, Err: reason, Delay: time.Hour}), "Fail")
		got := c.read(claim.Job.ID)
		if got.Status != status || got.Error == nil {
			c.stop("the job is %q with the error %s", got.Status, show(got.Error))
		}
		text := got.Error.Message
		if !strings.HasPrefix(text, "said \x00 and \"\\ 队列 <b>, then ") || !strings.HasSuffix(text, " end") || !utf8.ValidString(text) {
			c.broken("the reason %q is stored as %q; only the byte that is not UTF-8 may change", reason, text)
		}
	}
}

func failInvalidStatus(c *check) {
	claim := c.held()
	before := c.read(claim.Job.ID)
	for _, status := range []exyron.Status{"", exyron.StatusActive, exyron.StatusScheduled, exyron.StatusCompleted, "lost"} {
		if err := c.store.Fail(c.ctx, claim, exyron.Failure{Status: status}); err == nil || errors.Is(err, exyron.ErrClaimLost) {
			c.broken("Fail with the status %q returned the error %v", status, err)
		}
	}
	if diff := differences(c.read(claim.Job.ID), before); diff != "" {
		c.broken("the refused calls changed the job:\n%s", diff)
	}
	c.ok(c.store.Complete(c.ctx, claim, nil), "Complete after that")
}

func releasePlace(c *check) {
	jobs := c.jobs(6)
	jobs[1].Priority, jobs[4].Priority = 3, 3
	c.add(jobs[:4]...)
	first := c.claim(3) // 1, 0 and 2
	c.add(jobs[4:]...)
	released, err := c.store.Release(c.ctx, first, false)
	c.ok(err, "Release")
	if want := idsOf(jobs[1], jobs[0], jobs[2]); !sameIDs(released, want) {
		c.stop("Release returned the ids %q, want %q", released, want)
	}
	for i, claim := range first {
		want := *claim.Job
		want.Status, want.StartedAt = exyron.StatusPending, time.Time{}
		if diff := differences(c.read(claim.Job.ID), &want); diff != "" {
			c.broken("job %d is not as it was before the claim:\n%s", i, diff)
		}
	}
	if got, want := ids(c.claim(10)), idsOf(jobs[1], jobs[4], jobs[0], jobs[2], jobs[3], jobs[5]); !slices.Equal(got, want) {
		c.broken("after that the jobs came out in the order %q, want %q", got, want)
	}
}

func releaseCounts(c *check) {
	c.held()
	claims := []exyron.Claim{c.held(), c.held()}
	released, err := c.store.Release(c.ctx, claims, true)
	c.ok(err, "Release")
	if !sameIDs(released, ids(claims)) {
		c.broken("Release returned the ids %q, want %q", released, ids(claims))
	}
	for _, claim := range c.claim(10) {
		if claim.Job.Attempt != 2 {
			c.broken("the next run is attempt %d, want 2", claim.Job.Attempt)
		}
	}
}

func releaseOnlyHeld(c *check) {
	done, one, wrong := c.held(), c.held(), c.held()
	c.ok(c.store.Complete(c.ctx, done, nil), "Complete")
	wrong.Token += "x"
	job := c.job()
	job.Queue += " other"
	c.add(job)
	others, err := c.store.Claim(c.ctx, job.Queue, 1)
	c.ok(err, "Claim")
	if len(others) != 1 {
		c.stop("Claim returned %d jobs, want 1", len(others))
	}

	released, err := c.store.Release(c.ctx, []exyron.Claim{done, one, wrong, others[0], one}, false)
	c.ok(err, "Release")
	if want := idsOf(one.Job, others[0].Job); !sameIDs(released, want) {
		c.broken("Release returned the ids %q, want each job that was held once, %q", released, want)
	}
	for id, want := range map[string]exyron.Status{
		done.Job.ID: exyron.StatusCompleted, one.Job.ID: exyron.StatusPending,
		wrong.Job.ID: exyron.StatusActive, others[0].Job.ID: exyron.StatusPending,
	} {
		if got := c.read(id).Status; got != want {
			c.broken("a job is %q after that, want %q", got, want)
		}
	}
	if released, err := c.store.Release(c.ctx, nil, false); err != nil || len(released) > 0 {
		c.broken("Release without claims returned the ids %q and the error %v", released, err)
	}
}

func wrongToken(c *check) {
	claim := c.held()
	other := c.held()
	for _, token := range []string{"", "wrong", claim.Token + "x", other.Token} {
		c.refused(exyron.Claim{Job: claim.Job, Token: token})
	}
	// A job that waits has no token, and an empty one must not stand for that.
	waiting := c.job()
	c.add(waiting)
	c.refused(exyron.Claim{Job: waiting})
	c.ok(c.store.Complete(c.ctx, claim, nil), "Complete under the right token")
}

func unknownJob(c *check) {
	job := c.job()
	job.ID = "missing " + ulid.New()
	claim := exyron.Claim{Job: job, Token: "token"}
	c.is(c.store.Complete(c.ctx, claim, nil), exyron.ErrClaimLost, "Complete")
	c.is(c.store.Fail(c.ctx, claim, exyron.Failure{Status: exyron.StatusPending}), exyron.ErrClaimLost, "Fail")
	if released, err := c.store.Release(c.ctx, []exyron.Claim{claim}, false); err != nil || len(released) > 0 {
		c.broken("Release returned the ids %q and the error %v", released, err)
	}
	if lost, err := c.store.Confirm(c.ctx, []exyron.Claim{claim}); err != nil || !slices.Equal(lost, []string{job.ID}) {
		c.broken("Confirm returned the ids %q and the error %v, want the id of the missing job", lost, err)
	}
	_, err := c.store.Job(c.ctx, job.ID)
	c.is(err, exyron.ErrJobNotFound, "Job")
	if claims := c.claim(1); len(claims) > 0 {
		c.broken("there is a job to claim now")
	}
}

func wrongQueue(c *check) {
	held, beside := c.held(), c.held()
	other := c.queue + " other"
	job := *held.Job
	job.Queue = other
	wrong := exyron.Claim{Job: &job, Token: held.Token} // the right token, and a queue that is not the job's
	before := c.read(held.Job.ID)

	// A claim that is held is in the same call, and is confirmed all the same.
	lost, err := c.store.Confirm(c.ctx, []exyron.Claim{wrong, beside})
	if err != nil || !slices.Equal(lost, []string{held.Job.ID}) {
		c.broken("Confirm returned the ids %q and the error %v, want only the id of the job whose claim names another queue, %q", lost, err, held.Job.ID)
	}
	// Had the claim been confirmed in the queue that it names, this would take the job back there.
	if recovered, err := c.store.Recover(c.ctx, other, 0); err != nil || len(recovered) > 0 {
		c.broken("after that, Recover for the queue that the claim names returned the ids %q and the error %v, want none", recovered, err)
	}
	for _, count := range []bool{false, true} {
		if released, err := c.store.Release(c.ctx, []exyron.Claim{wrong}, count); err != nil || len(released) > 0 {
			c.broken("Release, counting an attempt: %t, returned the ids %q and the error %v, want none", count, released, err)
		}
	}
	if diff := differences(c.read(held.Job.ID), before); diff != "" {
		c.broken("the calls changed the job:\n%s", diff)
	}
	for _, queue := range []string{other, c.queue} {
		if claims, err := c.store.Claim(c.ctx, queue, 10); err != nil || len(claims) > 0 {
			c.broken("after that, Claim from the queue %q returned %d jobs and the error %v, want none: both jobs are still active", queue, len(claims), err)
		}
	}

	// The claim as it was handed out still holds.
	if lost, err := c.store.Confirm(c.ctx, []exyron.Claim{held, beside}); err != nil || len(lost) > 0 {
		c.broken("Confirm of the claims as they were handed out returned the ids %q and the error %v, want none", lost, err)
	}
	released, err := c.store.Release(c.ctx, []exyron.Claim{held}, false)
	if err != nil || !slices.Equal(released, []string{held.Job.ID}) {
		c.stop("Release of the claim as it was handed out returned the ids %q and the error %v, want %q", released, err, held.Job.ID)
	}
	if again := c.claimOne(); again.Job.ID != held.Job.ID || again.Job.Attempt != held.Job.Attempt {
		c.broken("then the job %q was handed out in attempt %d, want the job %q in attempt %d", again.Job.ID, again.Job.Attempt, held.Job.ID, held.Job.Attempt)
	}
}

func oneOutcome(c *check) {
	for range 20 {
		claim := c.held()
		var (
			all  sync.WaitGroup
			errs [6]error
		)
		for i := range errs {
			all.Go(func() {
				if i%2 == 0 {
					errs[i] = c.store.Complete(c.ctx, claim, nil)
				} else {
					errs[i] = c.store.Fail(c.ctx, claim, exyron.Failure{Status: exyron.StatusDead})
				}
			})
		}
		all.Wait()
		succeeded := 0
		for _, err := range errs {
			if err == nil {
				succeeded++
			} else {
				c.is(err, exyron.ErrClaimLost, "Complete or Fail")
			}
		}
		if succeeded != 1 {
			c.stop("%d of %d calls succeeded", succeeded, len(errs))
		}
	}
}
