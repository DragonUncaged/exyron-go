package redisstore

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"time"

	"github.com/redis/rueidis"

	exyron "github.com/DragonUncaged/exyron-go"
	"github.com/DragonUncaged/exyron-go/internal/fault"
	"github.com/DragonUncaged/exyron-go/internal/format"
)

const (
	batchSize = 512 // jobs for one run of enqueueJobs, as in the Node version
	groupSize = 512 // batches that are sent together
)

// batch is one run of a script that adds jobs: scheduleJob for a job that has a time, or
// enqueueJobs for some of one queue that have none.
type batch struct {
	script     script
	keys, args []string
	queue      string
	jobs       []*exyron.Job
}

// Enqueue implements [exyron.Enqueuer].
func (s *Store) Enqueue(ctx context.Context, jobs ...*exyron.Job) error {
	batches, err := s.batches(jobs)
	if err != nil {
		return err
	}
	if err := s.usable(ctx); err != nil {
		return err
	}
	var taken error // the first one
	for group := range slices.Chunk(batches, groupSize) {
		err := s.add(ctx, group)
		switch {
		case errors.Is(err, exyron.ErrJobExists): // The jobs of the other groups are still added.
			taken = cmp.Or(taken, err)
		case err != nil:
			return err
		}
	}
	return taken
}

// batches checks all jobs and distributes them. The jobs of a queue keep their order.
func (s *Store) batches(jobs []*exyron.Job) ([]*batch, error) {
	now := time.Now()
	if len(jobs) == 1 { // There is nothing to distribute.
		fields, runAt, err := encode(jobs[0], now)
		if err != nil {
			return nil, err
		}
		return []*batch{s.batch(jobs[0], runAt, now, fields)}, nil
	}
	var list []*batch
	growing := map[string]*batch{} // by queue
	ids := make(map[string]bool, len(jobs))
	twice := ""
	for _, job := range jobs {
		fields, runAt, err := encode(job, now)
		if err != nil {
			return nil, err
		}
		if ids[job.ID] {
			twice = job.ID
		}
		ids[job.ID] = true
		if b := growing[job.Queue]; b != nil && runAt.IsZero() && len(b.jobs) < batchSize {
			b.append(job, fields)
			continue
		}
		b := s.batch(job, runAt, now, fields)
		list = append(list, b)
		if runAt.IsZero() {
			growing[job.Queue] = b
		} else {
			delete(growing, job.Queue)
		}
	}
	if twice != "" {
		return nil, fault.New(exyron.ErrJobExists, "%q comes twice in the call", twice)
	}
	return list, nil
}

// encode returns the stored form of a job with the status that it gets, and its RunAt as it is stored.
func encode(job *exyron.Job, now time.Time) (fields []string, runAt time.Time, err error) {
	runAt = roundUp(job.RunAt)
	if !runAt.Equal(job.RunAt) {
		rounded := *job
		rounded.RunAt = runAt
		job = &rounded
	}
	fields, err = format.Encode(job) // It also checks the job, with the Status that was given.
	if err != nil {
		return nil, runAt, err
	}
	status := exyron.StatusPending
	if runAt.After(now) {
		status = exyron.StatusScheduled
	}
	fields[indexOf(fields, "status")] = string(status)
	return fields, runAt, nil
}

// roundUp returns t in whole milliseconds, so that no job is due before its RunAt.
func roundUp(t time.Time) time.Time {
	if whole := t.Truncate(time.Millisecond); whole.Before(t) {
		return whole.Add(time.Millisecond)
	}
	return t
}

// indexOf returns where the value of a field is in a list of names and values.
func indexOf(fields []string, name string) int {
	for i := 0; i < len(fields); i += 2 {
		if fields[i] == name {
			return i + 1
		}
	}
	panic("redisstore: a stored job has no field " + name)
}

func valueOf(fields []string, name string) string { return fields[indexOf(fields, name)] }

// batch returns a new batch with one job.
func (s *Store) batch(job *exyron.Job, runAt, now time.Time, fields []string) *batch {
	if runAt.IsZero() {
		return s.untimed(job, fields)
	}
	return s.timed(job, runAt, now, fields)
}

// untimed returns a batch to which more jobs of the queue can be appended. All jobs have the same
// fields.
func (s *Store) untimed(job *exyron.Job, fields []string) *batch {
	// Room for one job: the number of the fields, their names, and what append adds.
	args := make([]string, 0, 1+len(fields)/2+2+len(fields)/2)
	args = append(args, strconv.Itoa(len(fields)/2))
	for i := 0; i < len(fields); i += 2 {
		args = append(args, fields[i])
	}
	b := &batch{
		script: s.scripts.enqueueJobs,
		keys:   s.names.of(job.Queue).enqueueJobs,
		args:   args,
		queue:  job.Queue,
	}
	b.append(job, fields)
	return b
}

// append adds a job to a batch of untimed.
func (b *batch) append(job *exyron.Job, fields []string) {
	b.jobs = append(b.jobs, job)
	b.args = append(b.args, job.ID, valueOf(fields, "priority"))
	for i := 1; i < len(fields); i += 2 {
		b.args = append(b.args, fields[i])
	}
}

func (s *Store) timed(job *exyron.Job, runAt, now time.Time, fields []string) *batch {
	// A job without a priority here waits to be promoted. One that is due arrives in its queue at
	// once, unless it is not due yet by the clock of Redis.
	priority := ""
	if !runAt.After(now) {
		priority = valueOf(fields, "priority")
	}
	queue := job.Queue
	if _, listed := s.listed.Load(queue); listed {
		queue = ""
	}
	q := s.names.of(job.Queue)
	return &batch{
		script: s.scripts.scheduleJob,
		keys: []string{
			s.names.job(job.ID), s.names.scheduled, s.names.scheduledSeq, s.names.queues,
			q.seq, q.ready, q.priority,
		},
		args:  append([]string{strconv.FormatInt(runAt.UnixMilli(), 10), job.ID, queue, priority}, fields...),
		queue: job.Queue,
		jobs:  []*exyron.Job{job},
	}
}

// add sends batches together. It returns an ErrJobExists for the first job whose id is taken, but
// only if all others were added.
func (s *Store) add(ctx context.Context, batches []*batch) error {
	replies := s.send(ctx, batches)
	// Redis answers in order, so nothing is known about any batch from here on.
	resent := slices.IndexFunc(replies, hasNoAnswer)
	if resent < 0 {
		resent = len(replies)
	} else {
		copy(replies[resent:], s.send(ctx, batches[resent:]))
	}
	var taken error
	for i, b := range batches {
		refused, err := b.refused(replies[i])
		if err != nil {
			return fmt.Errorf("redisstore: enqueue: %w", err)
		}
		if b.script == s.scripts.scheduleJob && len(refused) == 0 {
			s.listed.Store(b.queue, true)
		}
		for _, job := range refused {
			if i >= resent {
				added, err := s.isStored(ctx, job)
				if err != nil {
					return err
				}
				if added {
					continue
				}
			}
			taken = cmp.Or(taken, fault.New(exyron.ErrJobExists, "%q", job.ID))
		}
	}
	return taken
}

// send runs the script of each batch once.
func (s *Store) send(ctx context.Context, batches []*batch) []rueidis.RedisResult {
	if len(batches) == 1 {
		b := batches[0]
		return []rueidis.RedisResult{s.ask(ctx, s.run(ctx, b.script, b.keys, b.args))}
	}
	return s.askAll(ctx, len(batches), func() []rueidis.RedisResult {
		// Both scripts are loaded first. If Redis did not have one of them, the batches with the
		// other one would be ahead of those before them in the call.
		commands := []rueidis.Completed{
			s.client.B().ScriptLoad().Script(s.scripts.enqueueJobs.text).Build(),
			s.client.B().ScriptLoad().Script(s.scripts.scheduleJob.text).Build(),
		}
		loads := len(commands)
		for _, b := range batches {
			commands = append(commands, s.command(b.script, b.keys, b.args))
		}
		return s.client.DoMulti(ctx, commands...)[loads:]
	})
}

// refused reads the reply for a batch and returns the jobs whose ids were taken.
func (b *batch) refused(reply rueidis.RedisResult) ([]*exyron.Job, error) {
	values, err := reply.ToArray()
	if err != nil {
		// scheduleJob answers with a number: 0 if the id is taken.
		added, err := reply.ToInt64()
		if err == nil && added == 0 {
			return b.jobs, nil
		}
		return nil, err
	}
	var refused []*exyron.Job
	for pair := range slices.Chunk(values, 2) {
		position, err := pair[0].AsInt64()
		if err != nil {
			return nil, err
		}
		reason, err := pair[1].ToString()
		if err != nil {
			return nil, err
		}
		job := b.jobs[position-1]
		if reason != "EXISTS" {
			return nil, fmt.Errorf("job %q: %s", job.ID, reason)
		}
		refused = append(refused, job)
	}
	return refused, nil
}

// isStored reports whether the store holds this very job. If its id is refused after a
// connection was lost, the first try has added it.
func (s *Store) isStored(ctx context.Context, job *exyron.Job) (bool, error) {
	stored, err := s.Job(ctx, job.ID)
	if err != nil {
		return false, err
	}
	return stored.ID == job.ID && stored.Queue == job.Queue && stored.Name == job.Name &&
		stored.CreatedAt.Equal(job.CreatedAt.Truncate(time.Millisecond)), nil
}
