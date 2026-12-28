package exyron

import (
	"encoding/json"
	"time"

	"github.com/DragonUncaged/exyron-go/internal/ulid"
)

// Status says where a job is in its life.
type Status string

// The states of a job.
const (
	// StatusPending is a job that waits to be run, for the first time or again.
	StatusPending Status = "pending"
	// StatusScheduled is a job that waits for the time in RunAt.
	StatusScheduled Status = "scheduled"
	// StatusActive is a job that a worker holds.
	StatusActive Status = "active"
	// StatusCompleted is a job whose handler succeeded.
	StatusCompleted Status = "completed"
	// StatusFailed is a job that was given up without going to the dead letters,
	// such as a dead job that was purged.
	StatusFailed Status = "failed"
	// StatusDead is a job in the dead letters: it failed and will not run again
	// by itself.
	StatusDead Status = "dead"
)

// Ended reports whether a job with this status has ended for good: it is completed, dead or failed,
// and will not run again by itself. A job that waits for another run has not ended.
func (s Status) Ended() bool {
	return s == StatusCompleted || s == StatusDead || s == StatusFailed
}

// Backoff says how the delay before a retry grows from one run to the next. Any
// other text, such as the "custom" of a Node job with a backoff function, works
// like BackoffExponential.
type Backoff string

// The kinds of backoff.
const (
	// BackoffFixed waits for the base each time.
	BackoffFixed Backoff = "fixed"
	// BackoffLinear waits for the base times the number of the run that failed.
	BackoffLinear Backoff = "linear"
	// BackoffExponential waits for the base, and twice as long after each run.
	BackoffExponential Backoff = "exponential"
)

// What a job has when nothing else is asked for, in every language.
const (
	defaultMaxAttempts = 3
	defaultTimeout     = 30 * time.Second
)

// Job is a job as every store keeps it. To add one, start from [Task.NewJob] or [NewJob]: a Job
// that is built by hand lacks what every job must have.
//
// A pointer is nil when the field is not set, which is not the same as empty text
// or zero. A time that is not set is the zero time. Times are kept to the millisecond.
// Durations are stored in whole milliseconds, rounded away from zero. The format allows
// longer ones than the 292 years of a [time.Duration], which stands for them then.
type Job struct {
	// ID is unique in the store. It is any text that is not empty: do not take it
	// apart, and do not sort by it.
	ID string
	// Queue is the queue the job waits in. It cannot be "job" or "lock".
	Queue string
	// Name says which handler runs the job.
	Name string
	// Payload is the input of the handler, as JSON. A job without input has null.
	Payload json.RawMessage
	// Status is changed by the store. A job that is added is pending, or scheduled if
	// RunAt is still to come.
	Status Status

	// Priority decides who goes first: the highest does. It is a whole number that fits
	// in 32 bits, and may be negative. Only a job that an early version of the Node
	// package stored on Redis can have another one, which is read as it is.
	Priority float64
	// Attempt is the number of the run this is, or will be. The first is 1.
	Attempt int
	// MaxAttempts is how many runs are allowed in all, the first included. Zero
	// allows one, like 1.
	MaxAttempts int

	// Backoff is how the delay before a retry grows.
	Backoff Backoff
	// BackoffBase is the delay that Backoff starts from. Not set, it is 1 second.
	//
	// A stored base that is finer than a nanosecond is rounded, so a delay can differ
	// from the Node version: by a millisecond at most if the base is 1 ms or more and
	// BackoffCap is not set.
	BackoffBase *time.Duration
	// BackoffCap is the longest delay before jitter. Not set, it is 5 minutes.
	BackoffCap *time.Duration
	// BackoffJitter moves each delay by up to 25% either way, at random. Not set,
	// it is on.
	BackoffJitter *bool

	// Timeout is how long one run may take. Zero means no limit.
	Timeout time.Duration
	// RunAt is when the job, or its next run, is due.
	RunAt time.Time
	// Deadline is kept for the program that set it. Nothing here acts on it.
	Deadline time.Time
	// Cron is the cron expression of a repeated job.
	Cron *string

	// Result is what the handler returned, as JSON. It is nil when there is none.
	// JSON null is a result, except on a job that is being added.
	Result json.RawMessage
	// Error is why the last run failed.
	Error *JobError
	// Meta is a JSON object with notes about the job. Nil is stored as {}.
	Meta json.RawMessage

	// SchemaVersion is the version of the payload. Use whole numbers, since
	// Postgres refuses others.
	SchemaVersion *float64

	// These are for the program that adds the job, and for plugins of the Node version.
	// They are stored and given back, and nothing here acts on them.
	TenantID       *string
	IdempotencyKey *string
	WorkflowID     *string
	StepID         *string
	ParentJobID    *string
	TraceID        *string
	SpanID         *string

	// CreatedAt is when the job was made.
	CreatedAt time.Time
	// StartedAt is when the job was last claimed. It stays while a retry waits.
	StartedAt time.Time
	// CompletedAt is when the job was last completed.
	CompletedAt time.Time
}

// JobError is what a store keeps about a run that failed. A pointer is nil when
// the field is not set.
//
// It is also the error of [Task.Call] and [Task.Await] for a job that ended without success. Get it
// with [errors.As].
type JobError struct {
	Message string `json:"message"`
	// Code, Category and Stack are set only by programs that store an error of
	// their own. A failed run sets none of them.
	Code     *string `json:"code,omitempty"`
	Stack    *string `json:"stack,omitempty"`
	Category *string `json:"category,omitempty"`
	// Retryable is true if the job went back to its queue.
	Retryable bool `json:"retryable"`
}

// Error returns the Message, or says that there is none.
func (e *JobError) Error() string {
	if e.Message == "" {
		return "no reason is stored"
	}
	return e.Message
}

// NewJob returns a job that is ready to be added: it has a new id, waits in the
// queue that is named after it, may run 3 times for 30 seconds each, and backs off
// exponentially. Change its fields before adding it.
//
// The payload is JSON already, and nothing is checked here. [Task.NewJob] makes a job from a value of
// your own.
func NewJob(name string, payload json.RawMessage) *Job {
	return &Job{
		ID:          ulid.New(),
		Queue:       name,
		Name:        name,
		Payload:     payload,
		Status:      StatusPending,
		Attempt:     1,
		MaxAttempts: defaultMaxAttempts,
		Backoff:     BackoffExponential,
		Timeout:     defaultTimeout,
		CreatedAt:   time.Now().UTC().Truncate(time.Millisecond),
	}
}
