package exyron

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"
)

// ErrShutdown is the [context.Cause] of a handler's context that ended because the worker
// stops and the time for running jobs is over.
var ErrShutdown = errors.New("the worker is shutting down")

const defaultShutdownTimeout = 25 * time.Second

// Handler runs a job. The result is stored with the job as JSON; nil stores none. An error
// gives the job another run after a delay, or sends it to the dead letters if MaxAttempts is
// reached. [Permanent] and [RetryAfter] let the handler decide that itself. A panic, a call of
// [runtime.Goexit] and a result that is not valid JSON count as errors.
//
// # Stopping in time
//
// The context ends when the job has run for as long as its Timeout allows, when the worker no
// longer has the job, or when the worker has to stop. [context.Cause] then returns
// [ErrJobTimeout], [ErrClaimLost] or [ErrShutdown]. Nothing can end a handler from outside, so
// pass the context on to everything that takes one, and look at it in long loops.
//
// Whatever the handler returns after its Timeout, or after the worker lost the job, is ignored.
// After ErrShutdown, the outcome still counts if the handler returns within a second and either
// succeeds or returns a Permanent or RetryAfter error. With any other error, the job goes back
// to its queue with this run counted.
//
// The context does not end when the context of [Worker.Run] does, but it has the same values.
//
// # Running twice
//
// Each job runs at least once, and can run more than once even if no run fails. A handler
// must be able to cope with that. [Worker] says when it happens.
//
// The job belongs to the handler, which may change it. That changes nothing in the store.
//
// [Handle] takes a function with types of your own instead.
type Handler func(ctx context.Context, job *Job) (result json.RawMessage, err error)

// Middleware does something before and after a job runs, or instead of it. It has the shape that is
// known from net/http:
//
//	func logged(next exyron.Handler) exyron.Handler {
//		return func(ctx context.Context, job *exyron.Job) (json.RawMessage, error) {
//			result, err := next(ctx, job)
//			log.Println(job.Name, job.ID, err)
//			return result, err
//		}
//	}
//
// It is called once for each name, by [Worker.Handle] or [Handle], and returns a function that runs
// for each job, in several goroutines at once.
//
// What next returns is the outcome of the handler, also when the payload did not fit the input of a
// [Task]. A panic in the handler, or in a middleware further in, comes out of next as a
// [*PanicError]. After the end of ctx, next returns its [context.Cause] without calling
// anything.
//
// What the function returns counts as if the handler had returned it, a panic of its own included.
// To keep a [Permanent] or [RetryAfter] error working, return it or wrap it. The function runs
// within the Timeout of the job.
//
// A job whose name has no handler goes to the dead letters without passing a middleware.
type Middleware func(next Handler) Handler

// WorkerConfig says what a [Worker] works on.
type WorkerConfig struct {
	// Queues has the queues to take jobs from, and how many jobs of each may run at the
	// same time. At least one queue is needed. The queues do not share their slots, so a
	// full queue does not hold up another one.
	//
	// The worker starts a goroutine for each slot.
	Queues map[string]int

	// Middleware runs around the handler of every job. The first one is the outermost.
	Middleware []Middleware

	// ShutdownTimeout is how long running jobs may go on after the context of
	// [Worker.Run] ended. Zero means 25 seconds. Run can take up to 5 seconds more to tell
	// the handlers and the store, so stay that much below the time that the system leaves
	// the program between asking it to stop and killing it.
	ShutdownTimeout time.Duration

	// OnEvent is told what the worker does. It may be nil.
	//
	// It is called directly, from the goroutine in which the thing happened: one that runs
	// jobs, or one that keeps the jobs of the worker. Several calls can run at the same
	// time. It must return quickly, since it holds up a slot or the confirming of jobs until
	// then. If it panics, that is logged with [log/slog] and the worker goes on.
	// It must not call [runtime.Goexit], including through a test's FailNow. The worker
	// goes on, but the job the event was about can run again.
	//
	// No call begins after Run returned, with one exception: if Run returned a
	// [ShutdownError] with Handlers or Calls, a call that was just about to begin still can.
	OnEvent func(Event)
}

// Worker takes jobs from a store, runs the [Handler] for each and stores the outcome. Make one
// with [NewWorker], add handlers with [Handle] or [Worker.Handle], and start it with [Worker.Run].
//
// While it runs, it also keeps the jobs moving for every program that shares the store: jobs
// whose RunAt has come go to their queues, and jobs of a program that is gone are put back.
//
// # What is guaranteed
//
// A job that was added runs until one run succeeds, a run ends it, or its runs are used up. At
// any time, only one program holds it, and only that one can store an outcome.
//
// A job can run again although a run did its work:
//
//   - if the program or the machine stops in the middle of a run;
//   - if the worker cannot reach the store for about a minute. The job then counts as given
//     up, and another worker can start it while the first run still goes on;
//   - if the outcome cannot be stored, see [OutcomeNotStored];
//   - if a run passes its Timeout or the end of a shutdown. The job is given back even if
//     the handler goes on, and what it does later is ignored.
//
// So a handler should do its work in a way that can be repeated, for example under a key that
// is made from the job's ID.
//
// # Handlers that go on
//
// A handler that ignores the end of its context keeps its goroutine and its memory. The slot
// becomes free after the timeout failure is stored or the worker learns that the claim is
// lost. When as many handlers go on as the queue has slots, the worker takes no more jobs
// from that queue until one returns, and sends a [QueueBlocked]. Jobs the worker already
// accepted can still start, up to one per slot.
type Worker struct {
	store  Storage
	config WorkerConfig

	mu       sync.Mutex
	handlers map[string]Handler
	started  bool
}

// NewWorker returns a worker for the queues in config. It does not use the store yet. The
// store stays open when the worker ends: close it after [Worker.Run] returned.
func NewWorker(store Storage, config WorkerConfig) (*Worker, error) {
	if store == nil {
		return nil, errors.New("a worker needs a store")
	}
	if len(config.Queues) == 0 {
		return nil, errors.New("a worker needs at least one queue")
	}
	queues := make(map[string]int, len(config.Queues))
	for name, slots := range config.Queues {
		if err := checkQueueName(name); err != nil {
			return nil, err
		}
		if slots < 1 {
			return nil, fmt.Errorf("queue %q needs at least one slot, not %d", name, slots)
		}
		queues[name] = slots
	}
	config.Queues = queues
	config.Middleware = slices.Clone(config.Middleware)
	for _, middleware := range config.Middleware {
		if middleware == nil {
			return nil, errors.New("a middleware of the worker is nil")
		}
	}
	if config.ShutdownTimeout < 0 {
		return nil, fmt.Errorf("the shutdown timeout is negative: %v", config.ShutdownTimeout)
	}
	if config.ShutdownTimeout == 0 {
		config.ShutdownTimeout = defaultShutdownTimeout
	}
	return &Worker{store: store, config: config, handlers: map[string]Handler{}}, nil
}

// Handle sets the handler for the jobs with this name, whatever their queue. It returns an
// error if the name is empty or has a handler already, if handler is nil, and once
// [Worker.Run] was called. For a function with types of your own, use [Handle].
//
// A job whose name has no handler goes to the dead letters. So programs that know different
// jobs need different queues.
func (w *Worker) Handle(name string, handler Handler) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	switch {
	case name == "":
		return errors.New("a handler needs the name of its jobs")
	case handler == nil:
		return fmt.Errorf("the handler for %q is nil", name)
	case w.started:
		return fmt.Errorf("the handler for %q comes too late: the worker was started", name)
	case w.handlers[name] != nil:
		return fmt.Errorf("there are two handlers for %q", name)
	}
	for _, middleware := range slices.Backward(w.config.Middleware) {
		next := handler
		handler = middleware(func(ctx context.Context, job *Job) (json.RawMessage, error) {
			return protect(ctx, next, job)
		})
		if handler == nil {
			return fmt.Errorf("a middleware returned nil for %q", name)
		}
	}
	w.handlers[name] = handler
	return nil
}

// Run works until ctx ends, and then stops in an orderly way:
//
//  1. It takes no more jobs, and gives back those that have not reached [JobStarted].
//  2. It waits for the running ones, up to ShutdownTimeout.
//  3. It ends the contexts of those that are left, with [ErrShutdown], and gives them one more
//     second.
//  4. It gives the rest back to their queues, with this run counted as an attempt.
//
// It returns nil if every job that had started ended in time and nothing was left behind, and a
// [*ShutdownError] otherwise. It returns even if a handler or the store does not, at most 5
// seconds after ShutdownTimeout.
//
// If the store holds another version of the format, or is closed, Run ends without waiting for
// ctx. It takes no more jobs, lets the running ones finish, and returns an error that matches
// [ErrFormatMismatch] or [ErrStoreClosed]. All other errors of the store are reported with a
// [StoreFailed], and the call is tried again.
//
// A worker runs once. Run returns an error at once if it was called before, or if there is no
// handler.
func (w *Worker) Run(ctx context.Context) error {
	w.mu.Lock()
	started, handlers := w.started, len(w.handlers)
	w.started = started || handlers > 0
	w.mu.Unlock()
	if started {
		return errors.New("the worker was started before; make a new one")
	}
	if handlers == 0 {
		return errors.New("the worker has no handler")
	}
	if ctx.Err() != nil {
		return nil
	}
	s := newSession(ctx, w)
	s.start() //nolint:contextcheck // newSession has made the contexts from ctx, for a stop in steps
	select {
	case <-ctx.Done():
	case <-s.broken:
	}
	return s.stop(ctx, w.config.ShutdownTimeout)
}

// queueNames returns the names in a fixed order.
func (c *WorkerConfig) queueNames() []string {
	names := make([]string, 0, len(c.Queues))
	for name := range c.Queues {
		names = append(names, name)
	}
	slices.Sort(names)
	return names
}

// ShutdownError is what [Worker.Run] returns if it could not stop cleanly. The numbers count
// jobs, unless they say otherwise. A job can be in more than one.
type ShutdownError struct {
	// TimedOut is how many were still running after ShutdownTimeout.
	TimedOut int
	// Returned is how many went back to their queues, those included that had not started.
	Returned int
	// Stranded is how many still belong to this worker in the store, because it did not take
	// their outcome or did not take them back. Another worker puts them back after about a
	// minute.
	Stranded int
	// Handlers is how many runs go on after their contexts ended, in the handler or in
	// OnEvent for their [JobStarted] event.
	Handlers int
	// Calls is how many calls of the store or of OnEvent have not returned although they
	// should have.
	Calls int
	// Err is an [ErrFormatMismatch] or [ErrStoreClosed] if that is why Run ended, joined with
	// the first error that left a job stranded. It is nil if there is neither.
	Err error
}

// Error returns the numbers as text.
func (e *ShutdownError) Error() string {
	text := fmt.Sprintf("the worker did not stop cleanly: %d jobs ran out of time, %d returned to their queues, "+
		"%d stranded; %d handlers and %d calls still go on", e.TimedOut, e.Returned, e.Stranded, e.Handlers, e.Calls)
	if e.Err != nil {
		text += ": " + e.Err.Error()
	}
	return text
}

// Unwrap returns Err.
func (e *ShutdownError) Unwrap() error { return e.Err }
