package exyron

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"time"
)

// lookEvery is how often a job is read while a call waits for it, if the store is no [JobWaiter].
const lookEvery = time.Second

// CallError is the error of [Task.Call] once it has made the job. It wraps the reason.
type CallError struct {
	// Job is the job that was made. Its ID is what [Task.Await] needs.
	Job *Job
	// Added is true if the store took the job. If it is false, Err comes from [Client.Enqueue], and
	// the store may have the job all the same.
	Added bool
	// Err is why there is no result.
	Err error
}

// Error returns the text of Err. If the job may be missing in the store, it says so.
func (e *CallError) Error() string {
	if e.Added {
		return e.Err.Error()
	}
	return fmt.Sprintf("job %q may not have been added: %v", e.Job.ID, e.Err)
}

// Unwrap returns Err.
func (e *CallError) Unwrap() error { return e.Err }

// Call adds a job, waits until it has ended, and returns its result. A worker has to run the job, in
// this program or in any other one that shares the store. It may be one of the Node version.
//
// It makes one job. That one runs like any other: it is run again after an error, as its options
// say, and it can run more than once even if no run fails, see [Worker]. Call waits until the job is
// completed, or is given up for good.
//
// ctx limits the wait and not the job, which has a [Timeout] for each run. When ctx ends, the job stays
// in its queue or goes on running. While the store cannot be reached, Call goes on trying, so give it a
// ctx that ends.
//
// # The result
//
// The result is read from JSON, as encoding/json does it. One that does not fit Out is an error,
// although the job is completed. A job without a result counts as one with the result null, which
// fits only an Out that has a nil, a struct without fields, and a type with an UnmarshalJSON method.
// If Out is [None], the result is not looked at.
//
// # After an error
//
// An error that is no [*CallError] comes before anything was added: from [Task.NewJob], or because
// of the rule for handlers below. A CallError has the job:
//
//   - If Added is false, the store may have the job or not, and [Client.Enqueue] says what the error
//     means. To make sure, pass the Job of the error to Client.Enqueue. Both nil and an [ErrJobExists]
//     then mean that the store has it, and Await gets the result.
//   - If Added is true and the error holds a [*JobError], the job ended without success. That is the
//     error that is stored with the job, with its Message and its Code.
//   - If Added is true and the error matches that of ctx, the job had not ended yet. Await goes on
//     waiting for it.
//
// Calling again makes another job, and then both can run.
//
// # In a handler
//
// A handler that waits for a job keeps its slot. If all slots of a queue wait for jobs of that same
// queue, none is left to run them, and nothing goes on. So Call returns an error if ctx is that of a
// handler and the job is for the queue that its worker took it from. There is no option to allow it. If
// you know that a slot stays free, use [Task.Enqueue] and Await, which do not check this. Call does
// not see a longer circle, where handlers of two queues call each other.
func (t Task[In, Out]) Call(ctx context.Context, client *Client, in In, options ...Option) (Out, error) {
	var none Out
	job, err := t.NewJob(in, options...)
	if err != nil {
		return none, err
	}
	if queue, _ := ctx.Value(queueKey{}).(string); queue == job.Queue {
		return none, fmt.Errorf("task %q: a handler of the queue %q cannot call a job of the same queue, "+
			"because nothing would go on once every slot waits; use Enqueue and Await if a slot stays free", t.name, queue)
	}
	if err := client.Enqueue(ctx, job); err != nil {
		return none, &CallError{Job: job, Err: err}
	}
	out, err := t.Await(ctx, client, job.ID)
	if err != nil {
		return none, &CallError{Job: job, Added: true, Err: err}
	}
	return out, nil
}

// Await waits until the job with this ID has ended, and returns its result. Use it for a job that was
// added before, by [Task.Enqueue] or a [Task.Call] that gave up, also in another program or after a
// restart. If the job has ended already, it returns at once. Any number of calls can wait for one job.
//
// The job must be one of this task. What [Task.Call] says about ctx, the result and a job that ended
// without success holds here too. If the store has no such job, or no longer has it, the error
// matches [ErrJobNotFound]. [Client.Await] waits for a job of any task and returns the job itself.
func (t Task[In, Out]) Await(ctx context.Context, client *Client, id string) (Out, error) {
	var none Out
	if err := t.settings.refused(t.name); err != nil {
		return none, err
	}
	job, err := client.Await(ctx, id)
	if err != nil {
		return none, fmt.Errorf("wait for job %q: %w", id, err)
	}
	return t.result(job)
}

// result returns the result of a job that has ended.
func (t Task[In, Out]) result(job *Job) (Out, error) {
	var out, none Out
	if job.Name != t.name {
		return none, fmt.Errorf("job %q is not one of the task %q: its name is %q", job.ID, t.name, job.Name)
	}
	if job.Status != StatusCompleted {
		reason := job.Error
		if reason == nil {
			reason = &JobError{}
		}
		return none, fmt.Errorf("job %q is %s: %w", job.ID, job.Status, reason)
	}
	if _, silent := any(out).(None); silent {
		return none, nil
	}
	result := job.Result
	if len(result) == 0 {
		result = json.RawMessage("null")
	}
	if string(bytes.TrimSpace(result)) == "null" && !takesNull(reflect.TypeFor[Out]()) {
		return none, fmt.Errorf("the result of job %q does not fit %v: it is null, or there is none", job.ID, reflect.TypeFor[Out]())
	}
	if err := json.Unmarshal(result, &out); err != nil {
		return none, fmt.Errorf("the result of job %q does not fit %v: %w", job.ID, reflect.TypeFor[Out](), err)
	}
	return out, nil
}

// Await waits until the job with this ID has ended, and returns the job: completed, dead or failed,
// see [Status.Ended]. If the job has ended already, it returns at once. Use it for a job whose task is
// not known here, or to see more than the result. [Task.Await] gives the result with the type of a
// task.
//
// It does not judge the outcome. A job that ended without success comes without an error, with its
// Status and its Error.
//
// ctx limits the wait and not the job. While the store cannot be reached, Await goes on trying, so give
// it a ctx that ends. If the store has no such job, or no longer has it, the error matches
// [ErrJobNotFound]. Any number of calls can wait for one job. With a store that is no [JobWaiter], each
// of them reads the job once a second.
func (c *Client) Await(ctx context.Context, id string) (*Job, error) {
	if waiter, ok := c.store.(JobWaiter); ok {
		return waiter.JobWait(ctx, id)
	}
	trouble := "" // why the last look failed, unless it was because of ctx
	for {
		job, err := c.store.Job(ctx, id)
		switch {
		case err == nil && job.Status.Ended():
			return job, nil
		case errors.Is(err, ErrJobNotFound), unusable(err):
			return nil, err
		case err == nil:
			trouble = ""
		case ctx.Err() == nil:
			trouble = err.Error()
		}
		if !sleep(ctx, lookEvery) {
			if trouble != "" {
				return nil, fmt.Errorf("%w; the last look at it failed: %s", ctx.Err(), trouble)
			}
			return nil, ctx.Err()
		}
	}
}

// queueKey is the key of the queue whose handler has the context.
type queueKey struct{}
