package exyron

import (
	"context"
	"encoding/json"
	"errors"
	"time"
)

var (
	// ErrClaimLost is the error for a claim that its caller no longer has: the job was
	// completed, failed, released or recovered, or never was claimed under that token.
	// The call changed nothing.
	ErrClaimLost = errors.New("the claim on the job is lost")
	// ErrJobExists is the error for adding a job with an id that is taken. An id is
	// taken for good, whatever became of its job.
	ErrJobExists = errors.New("the job already exists")
	// ErrJobNotFound is the error for reading a job that is not in the store.
	ErrJobNotFound = errors.New("the job was not found")
	// ErrStoreClosed is the error for using a store after Close.
	ErrStoreClosed = errors.New("the store is closed")
	// ErrFormatMismatch is the error for a store that holds another major version of
	// the storage format, or a version that cannot be read. The text of the error that a
	// store returns names both versions.
	ErrFormatMismatch = errors.New("the store holds another version of the storage format")
)

// The times that every program keeps that works on a queue. They belong to the storage format:
// all programs that share a queue have to agree on them, in whatever language they are written.
// [Keeper] says what each is for.
const (
	// ConfirmEvery is how often a program confirms each claim that it has.
	ConfirmEvery = 20 * time.Second
	// RecoverEvery is how often a program that works for a queue puts back the jobs of programs
	// that are gone.
	RecoverEvery = 30 * time.Second
	// RecoverAfter is how long a claim holds without being confirmed. It is the time to pass to
	// Recover.
	RecoverAfter = 60 * time.Second
)

// Storage is what every store does. The package storagetest checks the storage contract.
// A store with a server needs its own tests for a format version mismatch and for calls
// that fail partway through because the connection is lost.
//
// Calls. A store is safe for concurrent use, by many goroutines and by many programs. Each
// job changes as a whole or not at all. A call for several jobs changes them one by one
// unless its method says more, so after an error some may be changed and others not.
//
// Contexts. If the context is over before a call, the call changes nothing. If it ends
// during a call, the error does not tell whether the call took effect. Either way, the
// error matches that of the context with [errors.Is]. Each method says what to do then.
// If an argument is also refused, the call may return that error instead of the context
// error or [ErrStoreClosed].
//
// Ownership. Jobs and slices that go into a store or come out of it belong to the caller. A
// store does not change them and keeps none of them, so the caller may change them once
// the call has returned.
//
// Delivery. A job is handed out at least once, and can be handed out again while the
// first handler still runs, if its claim was not confirmed in time. Only one of the two
// can store an outcome.
//
// Time. A store keeps times to the millisecond. If a job has to wait for its RunAt, that is
// rounded up, so that no job is handed out before it is due.
//
// Whether a job is due, and when the Delay of a [Failure] is over, goes by the clock of the
// store: that of its server, or of this program if it has none. So a program whose clock is
// wrong starts no job too early or too late. But a RunAt is taken as it is, and one that was
// worked out from a wrong clock is as wrong as that.
//
// Versions. A store that shares its data with other programs reads the version of the
// format when it is opened, before it writes anything, and again every 20 seconds. If it is
// another major version, opening the store fails with an [ErrFormatMismatch]. If it becomes
// one later, so do Enqueue, Claim, Recover, Promote, and the methods of [Pauser] and
// [Waiter], while Complete, Fail, Release and Confirm still work for claims that were
// made before. CompleteAndClaim of [CompleteClaimer] then completes, and claims nothing.
type Storage interface {
	Enqueuer
	Claimer
	Keeper
	Reader

	// Close ends the use of the store. It interrupts calls that wait, and every later
	// call returns an [ErrStoreClosed]. Closing again does nothing and returns nil.
	//
	// It gives up no claim. Release those that did not start first, or they stay
	// active until they are recovered.
	Close() error
}

// Enqueuer adds jobs.
type Enqueuer interface {
	// Enqueue adds jobs to their queues. One whose RunAt is still to come is stored as
	// scheduled and waits for that time. Any other is stored as pending and can be
	// claimed at once. This does not depend on the Status that the job is given with.
	// If the clocks of this program and of the store disagree and RunAt lies between the
	// two, the job can get the other status or need a Promote first. It is never handed
	// out before it is due.
	//
	// It checks every job with [Job.Validate] first, and adds none if one is refused.
	// It returns an [ErrJobExists] if an id is taken, or comes twice in the call, and
	// leaves the job that has the id as it is. Some stores have then added the other
	// jobs of the call and some have not. [Reader] tells which.
	//
	// After an error that leaves the effect open, add the same jobs again: those that were
	// added the first time are refused.
	Enqueue(ctx context.Context, jobs ...*Job) error
}

// Claim is a job that was handed out to be run.
type Claim struct {
	// Job is the job as it was stored by the claim: active, with a new StartedAt. When a
	// store is given the claim again, it uses only the ID and the Queue, so those must
	// stay as they are.
	//
	// A claim whose Queue is not the queue that its job is in is a claim that the caller does
	// not have, whatever its token: Confirm returns its job as lost, Release does not return
	// it, and neither changes anything, in either queue. Complete, Fail and CompleteAndClaim
	// do not use the Queue. They go by the ID and the token, and the job is ended in the
	// queue that it is in.
	Job *Job
	// Token proves that the caller has the job. It is new for each claim, including
	// claims made in another store or after the data was replaced. Any text may be in
	// it: keep it as it is, and do not take it apart.
	Token string
}

// Failure says what becomes of a job after a run that did not complete it.
type Failure struct {
	// Status is what the job becomes: StatusPending for another run, StatusDead for the
	// dead letters, or StatusFailed to give it up without them. No other is allowed.
	Status Status
	// Delay is how long another run waits, rounded up to whole milliseconds and counted
	// by the clock of the store. Without one, the job arrives in its queue at once. It
	// does not matter for the other two.
	Delay time.Duration
	// Err is why the run failed. Only its text is stored, as it is, also if that is empty.
	// (A [Worker] passes the text "Error" for an error without one.) Nil stores no text: a
	// job that gets another run then keeps the error it had, and any other has none.
	Err error
}

// Claimer hands out jobs and takes their outcomes.
type Claimer interface {
	// Claim takes up to limit jobs from a queue and returns them in the order in which
	// they leave it. If it returns an error, it returns no jobs. It returns no jobs
	// and no error if no job is ready, the queue is paused, or limit is below 1.
	// It does not wait. When others claim from the same queue, it may return fewer
	// than there are.
	//
	// The highest Priority goes first, and within one priority the job that arrived
	// first. A job arrives when it is added, when it is promoted, and when it gets another
	// run without a delay. A store may take CreatedAt for the time of arrival. Then a job
	// that is promoted or gets another run has its place by CreatedAt, and jobs that were
	// made in the same millisecond leave in the order in which they were added.
	//
	// A job goes to one caller only, until its claim ends. A stored job that cannot
	// be read goes to the dead letters with the reason, and the others are still
	// returned.
	//
	// It returns an [ErrInvalidQueue] for a name that [CheckQueue] refuses.
	//
	// After an error that leaves the effect open, jobs may be claimed that no caller knows
	// of. Nobody confirms them, so Recover puts them back.
	Claim(ctx context.Context, queue string, limit int) ([]Claim, error)

	// Complete ends a claim after a run that succeeded. The job is completed and keeps
	// the result. Without a result (nil or empty), it keeps the one it had, if any.
	// It checks the result with [CheckResult]. Invalid JSON or invalid UTF-8 returns
	// an [ErrInvalidJob] and leaves the claim intact so the caller can retry.
	//
	// It returns an [ErrClaimLost] if the caller no longer has the job. That is also what
	// a second call gets after the first one worked.
	Complete(ctx context.Context, claim Claim, result json.RawMessage) error

	// Fail ends a claim after a run that did not succeed, as the failure says. Another run
	// counts one more Attempt, whatever MaxAttempts allows: that limit is for the caller
	// to keep. Text of the error that is not UTF-8 is replaced and does not stop the
	// call.
	//
	// It returns an [ErrClaimLost] in the same cases as Complete, and another error if
	// the failure has a Status that is not allowed.
	Fail(ctx context.Context, claim Claim, failure Failure) error

	// Release ends claims without an outcome, for jobs that did not run or were
	// interrupted. Each job is pending again at the place in its queue that it had, ahead
	// of those that arrived after it. With countAttempt, its Attempt goes up by one.
	//
	// It returns the ids of the jobs that it put back, in any order. A claim that the
	// caller no longer has is left out and is no error, so a second call returns none. So
	// is a claim that names another queue than the one its job is in, see [Claim].
	Release(ctx context.Context, claims []Claim, countAttempt bool) (released []string, err error)
}

// Keeper does the regular work that keeps jobs moving.
type Keeper interface {
	// Confirm tells the store that the caller is alive and still has these claims. Do
	// this every 20 seconds for each claim, from the time it is made until it ends. It may be
	// repeated at any time.
	//
	// It returns the ids of the jobs that the caller no longer has, in any order. They
	// are not confirmed, and that is no error. The job of a claim that names another queue
	// than the one it is in is among them, see [Claim].
	Confirm(ctx context.Context, claims []Claim) (lost []string, err error)

	// Recover puts back the active jobs of a queue whose claims were neither made nor
	// confirmed for the given time, because the program that had them is gone. How long a
	// job has been running does not matter. It works like Release without counting an
	// attempt, also while the queue is paused, and returns the ids of those jobs, in any
	// order.
	//
	// All programs that share a queue must agree on the time: it is 60 seconds, and each
	// worker calls this every 30 seconds. A time of zero takes back every active job of
	// the queue. It returns an [ErrInvalidQueue] for a name that [CheckQueue] refuses.
	Recover(ctx context.Context, queue string, unconfirmedFor time.Duration) (recovered []string, err error)

	// Promote moves up to limit jobs whose RunAt has come to their queues, those that were
	// due first before the others. It works on all queues, paused ones included. A
	// job that waited for its RunAt can be claimed after that, and never before it is due.
	// Some stores also hand out a job that is due without waiting for this call.
	//
	// It returns how many jobs it moved, and when the next job is due. That time has
	// passed already if there were more than limit, and is zero if no job waits for its
	// time. Another program can add a job that is due sooner, so look again now and
	// then. With a limit below 1 it moves none.
	//
	// It may be repeated at any time, and by several programs at once.
	Promote(ctx context.Context, limit int) (promoted int, next time.Time, err error)
}

// Reader reads jobs.
type Reader interface {
	// Job returns the job with this id as it is now, whatever its status. It returns an
	// [ErrJobNotFound] if there is none.
	Job(ctx context.Context, id string) (*Job, error)
}

// Pauser is for a [Storage] that can stop handing out the jobs of a queue. Find out with
// a type assertion whether a store has it.
//
// A pause holds for every program that shares the store, and stays when they end.
type Pauser interface {
	// Pause stops the claims from a queue, also those that wait for a job. Everything
	// else goes on: jobs can be added, promoted and recovered, and claims that were made
	// before can be confirmed and ended.
	//
	// It returns whether this call changed anything: false if the queue was paused already.
	// The queue does not need to have jobs. It returns an [ErrInvalidQueue] for a name that
	// [CheckQueue] refuses.
	Pause(ctx context.Context, queue string) (changed bool, err error)

	// Resume ends the pause of a queue. It returns whether this call changed anything:
	// false if the queue was not paused.
	Resume(ctx context.Context, queue string) (changed bool, err error)

	// Paused returns whether a queue is paused.
	Paused(ctx context.Context, queue string) (bool, error)
}

// Waiter is for a [Storage] that can wait for a job to arrive, so that a worker with
// nothing to do need not ask again and again. Find out with a type assertion whether a
// store has it.
type Waiter interface {
	// ClaimWait is like Claim, but if it would return no job, it waits until it can
	// return at least one. It sees each way in which a job becomes ready: added, promoted,
	// sent to another run, released, recovered, or in a queue that is resumed. How
	// soon it sees that depends on the store, but it takes no more than a few seconds. It
	// need not promote jobs, so another goroutine has to call Promote.
	//
	// It returns either jobs or an error, except for a limit below 1, with which it
	// returns neither at once. It waits until the context is over, and then returns the
	// error of the context. A job that was taken by then is returned, without an error.
	ClaimWait(ctx context.Context, queue string, limit int) ([]Claim, error)
}

// CompleteClaimer is for a [Storage] that can complete a job and claim the next one in a single
// call, which saves a busy worker every second one. Find out with a type assertion whether a store
// has it.
type CompleteClaimer interface {
	// CompleteAndClaim is Complete, followed by a Claim of one job from a queue, which need not be
	// the one that the completed job was in. It returns the claim on that job, or nil if there is
	// none.
	//
	// An error is about the completion, and is one that Complete returns too. No job comes with it.
	// If the store refuses the completion, it claims nothing.
	//
	// That no job is ready or that the queue is paused is no error. A next job that cannot be read
	// goes to the dead letters, as with Claim, and no other need be returned in its place. If the
	// claim fails, but not the completion, there is no job and no error either.
	//
	// It returns an [ErrInvalidQueue] for a name that [CheckQueue] refuses, and then completes
	// nothing.
	//
	// After an error that leaves the effect open, and also when the store had to find out by a
	// second try that the job is completed, a job may be claimed that no caller knows of. Nobody
	// confirms it, so Recover puts it back.
	CompleteAndClaim(ctx context.Context, claim Claim, result json.RawMessage, queue string) (next *Claim, err error)
}

// JobWaiter is for a [Storage] that can wait for a job to end. [Task.Call] and [Task.Await] use it. With
// any other store, each of them reads its job once a second. Find out with a type assertion whether
// a store has it.
type JobWaiter interface {
	// JobWait is like Job, but returns the job only once it has ended, see [Status.Ended]. It returns
	// at once if that is so already. How soon it sees the end depends on the store, but it takes no
	// more than a few seconds.
	//
	// It returns an [ErrJobNotFound] if there is no such job, also if the job goes away while it
	// waits. While the store cannot be reached, it goes on trying. It waits until the context is over,
	// and then returns the error of the context.
	//
	// Thousands of calls can wait at the same time. They should not cost the store a question each,
	// again and again.
	JobWait(ctx context.Context, id string) (*Job, error)
}
