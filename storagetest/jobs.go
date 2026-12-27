package storagetest

import (
	"encoding/json"
	"time"

	exyron "github.com/DragonUncaged/exyron-go"
	"github.com/DragonUncaged/exyron-go/internal/ulid"
)

// jobPromises are about adding and reading jobs.
func jobPromises() []promise {
	return []promise{
		{"Enqueue/keeps every field", "Enqueue stores a job with all its fields, and Job reads it", keepsEveryField},
		{"Enqueue/keeps apart unset and empty", "a field that is not set stays apart from one that is empty or zero", keepsUnsetFields},
		{"Enqueue/status", "Enqueue works out the status from RunAt: scheduled if that is still to come, and else pending", worksOutStatus},
		{"Enqueue/refuses invalid jobs", "Enqueue adds no job of a call if one of them is refused", refusesInvalidJobs},
		{"Enqueue/an id is taken for good", "an id is taken for good, and adding it again leaves its job as it is", idIsTaken},
		{"Enqueue/an id twice in a call", "Enqueue refuses an id that comes twice in a call", idTwiceInCall},
		{"Enqueue/copies", "Enqueue does not change a job, and what the caller does with it afterwards does not reach the store", enqueueCopies},
		{"Job/not found", "Job returns ErrJobNotFound for an id that is not in the store", jobNotFound},
		{"Job/copies", "what the caller does with a job that was read does not reach the store", jobCopies},
	}
}

// fullJob returns a job with every field set, to values that every kind of store can hold.
func (c *check) fullJob() *exyron.Job {
	now := time.Now().UTC().Truncate(time.Millisecond)
	return &exyron.Job{
		ID:             "any text: " + ulid.New(),
		Queue:          c.queue,
		Name:           "ünïcode 队列",
		Payload:        json.RawMessage(`{"to":["a","b"],"text":"\"quoted\" \\ <b> 队列","n":-1.5}`),
		Status:         exyron.StatusPending,
		Priority:       -7,
		Attempt:        2,
		MaxAttempts:    9,
		Backoff:        exyron.BackoffLinear,
		BackoffBase:    new(1500 * time.Millisecond),
		BackoffCap:     new(90 * time.Second),
		BackoffJitter:  new(false),
		Timeout:        45 * time.Second,
		RunAt:          now.Add(-time.Hour),
		Deadline:       now.Add(time.Hour),
		Cron:           new("0 2 * * *"),
		Result:         json.RawMessage(`{"part":1}`),
		Error:          &exyron.JobError{Message: "older", Code: new("E_OLD"), Stack: new("at a\nat b"), Category: new("transient"), Retryable: true},
		Meta:           json.RawMessage(`{"progress":50}`),
		SchemaVersion:  new(4.0),
		TenantID:       new("tenant"),
		IdempotencyKey: new("key"),
		WorkflowID:     new("workflow"),
		StepID:         new("step"),
		ParentJobID:    new("parent"),
		TraceID:        new("trace"),
		SpanID:         new("span"),
		CreatedAt:      now.Add(-3 * time.Hour),
		StartedAt:      now.Add(-2 * time.Hour),
		CompletedAt:    now.Add(-90 * time.Minute),
	}
}

func keepsEveryField(c *check) {
	job := c.fullJob()
	c.add(job)
	if diff := differences(c.read(job.ID), job); diff != "" {
		c.broken("the job that was read differs from the one that was added:\n%s", diff)
	}
}

func keepsUnsetFields(c *check) {
	unset, empty := c.job(), c.job()
	unset.Meta, unset.Backoff = nil, ""
	empty.Timeout, empty.MaxAttempts, empty.Payload = 0, 0, json.RawMessage("null")
	empty.BackoffBase, empty.BackoffCap, empty.BackoffJitter = new(time.Duration(0)), new(time.Duration(0)), new(true)
	empty.SchemaVersion = new(0.0)
	for _, text := range []**string{
		&empty.TenantID, &empty.IdempotencyKey, &empty.WorkflowID, &empty.StepID,
		&empty.ParentJobID, &empty.TraceID, &empty.SpanID, &empty.Cron,
	} {
		*text = new("")
	}
	c.add(unset, empty)

	// These two have a default, which is what is read back.
	unset.Meta, unset.Backoff = json.RawMessage("{}"), exyron.BackoffExponential
	empty.Meta = json.RawMessage("{}")
	for name, job := range map[string]*exyron.Job{"nothing set": unset, "everything empty": empty} {
		if diff := differences(c.read(job.ID), job); diff != "" {
			c.broken("a job with %s is read as another one:\n%s", name, diff)
		}
	}
}

func worksOutStatus(c *check) {
	now := time.Now()
	past, future := c.job(), c.job()
	past.Status, past.RunAt = exyron.StatusScheduled, now.Add(-time.Minute)
	future.Status, future.RunAt = exyron.StatusPending, now.Add(time.Hour).Truncate(time.Millisecond).Add(100*time.Microsecond)
	c.add(past, future)

	if got := c.read(past.ID).Status; got != exyron.StatusPending {
		c.broken("a job that was due a minute ago is %q", got)
	}
	got := c.read(future.ID)
	if got.Status != exyron.StatusScheduled {
		c.broken("a job that is due in an hour is %q", got.Status)
	}
	if early := future.RunAt.Sub(got.RunAt); early > 0 || early <= -time.Millisecond {
		c.broken("RunAt was %v and is kept as %v; it has to be rounded up to the millisecond, or the job is handed out too early", future.RunAt, got.RunAt)
	}
	if claims := c.claim(5); !sameIDs(ids(claims), []string{past.ID}) {
		c.broken("Claim returned the jobs %q, want only the one that is due, %q", ids(claims), past.ID)
	}
}

func refusesInvalidJobs(c *check) {
	for name, bad := range map[string]struct {
		change func(*exyron.Job)
		want   error
	}{
		"no payload":             {func(j *exyron.Job) { j.Payload = nil }, exyron.ErrInvalidJob},
		"an empty id":            {func(j *exyron.Job) { j.ID = "" }, exyron.ErrInvalidJob},
		"a negative MaxAttempts": {func(j *exyron.Job) { j.MaxAttempts = -1 }, exyron.ErrInvalidJob},
		"a priority of 1.5":      {func(j *exyron.Job) { j.Priority = 1.5 }, exyron.ErrInvalidJob},
		"a priority of 2^31":     {func(j *exyron.Job) { j.Priority = 1 << 31 }, exyron.ErrInvalidJob},
		"a payload not in JSON":  {func(j *exyron.Job) { j.Payload = json.RawMessage("{") }, exyron.ErrInvalidJob},
		"the queue job":          {func(j *exyron.Job) { j.Queue = "job" }, exyron.ErrInvalidQueue},
		"the queue lock":         {func(j *exyron.Job) { j.Queue = "lock" }, exyron.ErrInvalidQueue},
	} {
		good, refused := c.job(), c.job()
		bad.change(refused)
		c.is(c.store.Enqueue(c.ctx, good, refused), bad.want, "Enqueue of a good job and one with "+name)
		_, err := c.store.Job(c.ctx, good.ID)
		c.is(err, exyron.ErrJobNotFound, "Job for the good job beside one with "+name)
	}
	if claims := c.claim(20); len(claims) > 0 {
		c.broken("%d jobs of the refused calls can be claimed", len(claims))
	}
}

func idIsTaken(c *check) {
	// The states come first, because each of them needs the only job in the queue.
	states := map[string]*exyron.Job{}
	keep := func(name string, claim exyron.Claim) { states[name] = c.read(claim.Job.ID) }

	completed, dead, active := c.held(), c.held(), c.held()
	c.ok(c.store.Complete(c.ctx, completed, nil), "Complete")
	c.ok(c.store.Fail(c.ctx, dead, exyron.Failure{Status: exyron.StatusDead}), "Fail")
	keep("completed", completed)
	keep("dead", dead)
	keep("active", active)
	waiting, delayed := c.job(), c.job()
	delayed.RunAt = time.Now().Add(time.Hour)
	c.add(waiting, delayed)
	states["waiting"], states["delayed"] = c.read(waiting.ID), c.read(delayed.ID)

	for name, before := range states {
		other := c.job()
		other.ID, other.Payload, other.Priority = before.ID, json.RawMessage(`"other"`), 5
		c.is(c.store.Enqueue(c.ctx, other), exyron.ErrJobExists, "Enqueue with the id of a job that is "+name)
		if diff := differences(c.read(before.ID), before); diff != "" {
			c.broken("this changed the job that is %s:\n%s", name, diff)
		}
	}
	if claims := c.claim(20); !sameIDs(ids(claims), []string{waiting.ID}) {
		c.broken("then Claim returned the jobs %q, want only the one that waited, %q", ids(claims), waiting.ID)
	}
}

func idTwiceInCall(c *check) {
	twice := c.job()
	c.is(c.store.Enqueue(c.ctx, twice, c.job(), twice), exyron.ErrJobExists, "Enqueue")
	seen := 0
	for _, claim := range c.claim(5) {
		if claim.Job.ID == twice.ID {
			seen++
		}
	}
	if seen > 1 {
		c.broken("the job can be claimed %d times", seen)
	}
}

func enqueueCopies(c *check) {
	job := c.fullJob()
	job.Meta, job.Backoff, job.RunAt = nil, "", time.Now().Add(time.Hour) // what a store works out by itself
	before := fields(job)
	c.add(job)
	for i, field := range fields(job) {
		if field != before[i] {
			c.broken("Enqueue changed %s of the job it was given from %s to %s", field.name, before[i].value, field.value)
		}
	}

	stored := c.read(job.ID)
	scribble(job)
	if diff := differences(c.read(job.ID), stored); diff != "" {
		c.broken("after the caller changed its job, the store has another one:\n%s", diff)
	}
}

func jobNotFound(c *check) {
	job, err := c.store.Job(c.ctx, "missing "+ulid.New())
	c.is(err, exyron.ErrJobNotFound, "Job")
	if job != nil {
		c.broken("Job returned a job with its error: %+v", job)
	}
}

func jobCopies(c *check) {
	job := c.fullJob()
	c.add(job)
	scribble(c.read(job.ID))
	if diff := differences(c.read(job.ID), job); diff != "" {
		c.broken("after the caller changed the job that it read, the store has another one:\n%s", diff)
	}
}
