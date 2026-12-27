package exyron

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/DragonUncaged/exyron-go/internal/fault"
)

// Client is what a program uses to add jobs, to look at them, and to pause queues. Make one with
// [NewClient].
//
// A Client may be used by many goroutines at once. It starts none itself and holds nothing that
// has to be closed.
type Client struct {
	store   Storage
	enqueue EnqueueFunc
}

// ClientConfig says how a [Client] works. The zero value is ready to use.
type ClientConfig struct {
	// Middleware runs around each [Client.Enqueue], and so also around [Task.Enqueue]. The
	// first one is the outermost.
	Middleware []EnqueueMiddleware
}

// EnqueueFunc adds jobs. It is a step on the way from [Client.Enqueue] to the store.
type EnqueueFunc func(ctx context.Context, jobs []*Job) error

// EnqueueMiddleware does something before and after jobs are added. It is called once, by
// [NewClient], and returns a function that is called once for each call of [Client.Enqueue],
// whether that is for one job or for several. Several calls can run at the same time.
//
// The function can
//
//   - change the jobs. They are the jobs of the caller, who sees the changes. They are checked
//     again after the last middleware;
//   - refuse them, by returning an error without calling next. Then none is stored;
//   - look at the error of next, which is the one of the store, and return it or another one.
//     If it hides the error behind another one, it should wrap it, so that the caller can find
//     out whether to add the jobs again.
//
// The caller takes nil to mean that all jobs are stored. So pass on all of them, or return an
// error.
//
// A caller that adds the same jobs again after an error sends them through the middleware again, as
// they were left the first time. Retrying safely relies on sending each job to the store with the
// same ID each time. Leave the ID alone or always derive the same ID for that job.
type EnqueueMiddleware func(next EnqueueFunc) EnqueueFunc

// NewClient returns a client for a store. It does not use the store yet. The store still belongs to
// the caller, who closes it when neither the client nor a [Worker] needs it any more.
func NewClient(store Storage, config ClientConfig) (*Client, error) {
	if store == nil {
		return nil, errors.New("a client needs a store")
	}
	c := &Client{store: store}
	c.enqueue = c.add
	if len(config.Middleware) > 0 {
		c.enqueue = c.checkAndAdd
	}
	for _, middleware := range slices.Backward(config.Middleware) {
		if middleware == nil {
			return nil, errors.New("a middleware of the client is nil")
		}
		if c.enqueue = middleware(c.enqueue); c.enqueue == nil {
			return nil, errors.New("a middleware of the client returned nil")
		}
	}
	return c, nil
}

// Enqueue adds jobs, which may be of different tasks and for different queues. Make them with
// [Task.NewJob]; [Task.Enqueue] does both for a single job. Without jobs it does nothing.
//
// All jobs are checked with [Job.Validate] before the first one is stored.
//
// # After an error
//
//   - [ErrInvalidJob] or [ErrInvalidQueue]: no job was added. The error says which one is wrong.
//   - [ErrJobExists]: the store has a job with the ID of one of these, and left it as it was. Of
//     the others, some stores have added those that are new, and some have added none.
//   - Any other error, that of an ended ctx included: all jobs may have been added, or some, or
//     none.
//
// This holds for the errors of the client and of the store. A middleware can return errors of its
// own, even one that matches ErrInvalidJob, and it can do so after the jobs were stored.
//
// To make sure that all jobs are added, and none twice, add the same jobs again, each in a call of its
// own. Both nil and ErrJobExists then mean that the store has the job. This relies on the store
// receiving the same ID each time. See [EnqueueMiddleware]. Make each job only once, since making
// it again gives it a new ID and both jobs can run.
func (c *Client) Enqueue(ctx context.Context, jobs ...*Job) error {
	if len(jobs) == 0 {
		return nil
	}
	if err := checkJobs(jobs); err != nil {
		return err
	}
	return c.enqueue(ctx, jobs)
}

// add is where every job goes to the store.
func (c *Client) add(ctx context.Context, jobs []*Job) error {
	return c.store.Enqueue(ctx, jobs...)
}

func (c *Client) checkAndAdd(ctx context.Context, jobs []*Job) error {
	if err := checkJobs(jobs); err != nil {
		return fmt.Errorf("after the middleware: %w", err)
	}
	return c.add(ctx, jobs)
}

// checkJobs checks the jobs of one call, and says which one is wrong.
func checkJobs(jobs []*Job) error {
	if len(jobs) == 1 {
		return checkJob(jobs[0])
	}
	places := make(map[string]int, len(jobs))
	for i, job := range jobs {
		err := checkJob(job)
		if err == nil {
			if first, twice := places[job.ID]; twice {
				err = fault.New(ErrInvalidJob, "it has the same ID as job %d", first+1)
			}
			places[job.ID] = i
		}
		if err != nil {
			return fmt.Errorf("job %d of %d: %w", i+1, len(jobs), err)
		}
	}
	return nil
}

func checkJob(job *Job) error {
	if job == nil {
		return fault.New(ErrInvalidJob, "it is nil")
	}
	return job.Validate()
}

// Job returns the job with this ID as it is now: its Status, its Result if it is completed, and
// its Error if a run failed. It returns an [ErrJobNotFound] if the store has no such job.
func (c *Client) Job(ctx context.Context, id string) (*Job, error) {
	return c.store.Job(ctx, id)
}

// Pause stops jobs of a queue from starting, in every program that shares the store, until
// [Client.Resume]. The pause stays when the programs end. Jobs that run already go on, and jobs can
// still be added. A [Worker] can take a second or so to notice.
//
// It returns whether this call changed anything: false if the queue was paused already. The queue
// does not need to have jobs, so a wrong name is not noticed. It returns an [ErrInvalidQueue] for a
// name that no queue may have.
//
// With any other name, the error matches [errors.ErrUnsupported] if the store cannot pause queues.
// The same goes for Resume and [Client.Paused].
func (c *Client) Pause(ctx context.Context, queue string) (changed bool, err error) {
	pauser, err := c.pauser(queue)
	if err != nil {
		return false, err
	}
	return pauser.Pause(ctx, queue)
}

// Resume ends the pause of a queue, whichever program began it. It returns whether this call changed
// anything: false if the queue was not paused. Its errors are those of [Client.Pause].
func (c *Client) Resume(ctx context.Context, queue string) (changed bool, err error) {
	pauser, err := c.pauser(queue)
	if err != nil {
		return false, err
	}
	return pauser.Resume(ctx, queue)
}

// Paused returns whether a queue is paused, by whatever program. Its errors are those of
// [Client.Pause].
func (c *Client) Paused(ctx context.Context, queue string) (bool, error) {
	pauser, err := c.pauser(queue)
	if err != nil {
		return false, err
	}
	return pauser.Paused(ctx, queue)
}

func (c *Client) pauser(queue string) (Pauser, error) {
	if err := checkQueueName(queue); err != nil {
		return nil, err
	}
	pauser, ok := c.store.(Pauser)
	if !ok {
		return nil, fmt.Errorf("the store (%T) cannot pause queues: %w", c.store, errors.ErrUnsupported)
	}
	return pauser, nil
}
