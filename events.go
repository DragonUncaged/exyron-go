package exyron

import "time"

// Event is something that a [Worker] did or noticed. Use a type switch to tell which:
//
//   - about one run of a job: [JobStarted], and then one of [JobCompleted], [JobRetried],
//     [JobDead], [JobReturned], [JobClaimLost] and [OutcomeNotStored]. A job given back before
//     JobStarted is silent. The second event can be absent if Run returned before the outcome
//     was stored;
//   - about a queue: [QueuePaused], [QueueResumed], [QueueBlocked], [QueueUnblocked] and
//     [JobsRecovered];
//   - about the store: [StoreFailed].
//
// Later versions can have more of them.
type Event interface{ event() }

// JobInfo says which job an [Event] is about, and which run of it.
type JobInfo struct {
	ID      string
	Queue   string
	Name    string
	Attempt int
}

// JobStarted marks the beginning of a run. Time spent in OnEvent counts toward the job's
// Timeout. If the run's context ends before OnEvent returns, the worker skips the handler
// and ends the run with the context's cause.
type JobStarted struct{ JobInfo }

// JobCompleted is sent when a job succeeded and that is stored.
type JobCompleted struct{ JobInfo }

// JobRetried is sent when a run failed and the job is back in its queue for another one.
type JobRetried struct {
	JobInfo
	// Delay is how long the next run waits.
	Delay time.Duration
	// Err is why the run failed: what the handler returned, a [*PanicError] with the stack, or
	// an [ErrJobTimeout].
	Err error
}

// JobDead is sent when a job is in the dead letters. If no handler has the name of the job, it
// comes without a JobStarted.
type JobDead struct {
	JobInfo
	// Err is why the last run failed, as in [JobRetried].
	Err error
}

// JobReturned is sent when shutdown cuts a run short and the job is given back with the
// attempt counted. If the answer to the first try was lost, the event can also come for a
// job another worker had taken over by then.
type JobReturned struct{ JobInfo }

// JobClaimLost is sent when the worker finds out that it no longer has a job: the worker could
// not confirm it in time, so another one may be running it. The outcome of this run is not
// stored.
//
// In rare cases it was stored after all: if the answer of the store got lost, and the job was
// taken for its next run before the worker could look.
type JobClaimLost struct{ JobInfo }

// OutcomeNotStored is sent when the worker gives up a job because the store does not take its
// outcome, or does not take back a job that was cut short. The worker tries for about a minute, or until
// the end of a shutdown.
//
// The job is put back later by a worker that can reach the store, and runs again.
type OutcomeNotStored struct {
	JobInfo
	// Err is the last error of the store.
	Err error
}

// JobsRecovered is sent when this worker put back jobs of a queue whose holder, mostly a program
// that is gone, no longer confirmed them.
type JobsRecovered struct {
	Queue string
	IDs   []string
}

// QueuePaused is sent when the worker sees that a queue is paused, by whatever program.
type QueuePaused struct{ Queue string }

// QueueResumed is sent when the worker sees that the pause of a queue is over.
type QueueResumed struct{ Queue string }

// QueueBlocked is sent when the worker has accepted no new jobs from a queue for at least a
// second because as many handlers go on after the end of their context as the queue has slots.
// Jobs the worker already accepted can still start.
type QueueBlocked struct {
	Queue string
	// Handlers is how many of them go on.
	Handlers int
}

// QueueUnblocked is sent after a [QueueBlocked], when the worker takes jobs again.
type QueueUnblocked struct{ Queue string }

// StoreFailed is sent when a call of the store failed. The worker tries again after a pause
// that grows from a tenth of a second to 5 seconds.
type StoreFailed struct {
	// Call names the method of [Storage], [Pauser] or [Waiter] being tried. Complete also stands for
	// CompleteAndClaim of a [CompleteClaimer].
	Call string
	// Queue is empty if the call was not for one queue.
	Queue string
	Err   error
}

func (JobStarted) event()       {}
func (JobCompleted) event()     {}
func (JobRetried) event()       {}
func (JobDead) event()          {}
func (JobReturned) event()      {}
func (JobClaimLost) event()     {}
func (OutcomeNotStored) event() {}
func (JobsRecovered) event()    {}
func (QueuePaused) event()      {}
func (QueueResumed) event()     {}
func (QueueBlocked) event()     {}
func (QueueUnblocked) event()   {}
func (StoreFailed) event()      {}
