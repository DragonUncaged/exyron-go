package exyron

import (
	"fmt"
	"math"
	"time"
	"unicode/utf8"

	"github.com/DragonUncaged/exyron-go/internal/fault"
)

// Option sets one thing about the jobs of a [Task], or about a single job. An option that is
// given for a job wins over the one of its task, and a later one wins over an earlier one.
//
// A value that cannot be used is an error when the job is made. Nothing is rounded to the
// nearest allowed value, except that durations and times are stored in whole milliseconds,
// rounded up.
type Option func(*settings)

// settings is what the options of a task, and then those of a job, add up to.
type settings struct {
	queue       string // empty for the name of the task
	priority    int
	delay       time.Duration
	at          time.Time
	maxAttempts int
	timeout     time.Duration
	backoff     Backoff
	base, limit *time.Duration
	jitter      *bool

	// err is about the first option that was refused. No job is made then, so it does not matter
	// whether the settings have the refused value.
	err error
}

func defaultSettings() settings {
	return settings{maxAttempts: defaultMaxAttempts, timeout: defaultTimeout, backoff: BackoffExponential}
}

func (s *settings) apply(options []Option) {
	for _, option := range options {
		if option == nil {
			s.refuse("an option is nil")
			continue
		}
		option(s)
	}
}

func (s *settings) refuse(format string, args ...any) {
	s.fail(fault.New(ErrInvalidJob, format, args...))
}

func (s *settings) notNegative(what string, d time.Duration) {
	if d < 0 {
		s.refuse("the %s is negative: %v", what, d)
	}
}

func (s *settings) fail(err error) {
	if s.err == nil {
		s.err = err
	}
}

// refused returns what is wrong with a task of this name, or with one of its jobs.
func (s *settings) refused(task string) error {
	if task == "" {
		return fault.New(ErrInvalidJob, "a task needs a name")
	}
	if s.err != nil {
		return fmt.Errorf("task %q: %w", task, s.err)
	}
	return nil
}

// Defaults resets the settings from earlier options, including those of the task. The job then
// waits in the queue named after its task and is ready to start at once, unless later options say
// otherwise. A refused option still causes an error.
func Defaults() Option {
	return func(s *settings) {
		err := s.err
		*s = defaultSettings()
		s.err = err
	}
}

// Queue says which queue the job waits in. Without it, that is the one with the name of the
// task. The name cannot be empty, "job" or "lock".
//
// Only a worker that has this queue in its [WorkerConfig] runs the job.
func Queue(name string) Option {
	return func(s *settings) {
		switch err := checkQueueName(name); {
		case err != nil:
			s.fail(err)
		case !utf8.ValidString(name):
			s.refuse("the queue %q is not UTF-8", name)
		default:
			s.queue = name // not before, since Task.Queue returns it
		}
	}
}

// Priority decides who goes first among the jobs that wait in a queue: the highest does. It may
// be negative, and has to fit in 32 bits. The default is 0.
func Priority(n int) Option {
	return func(s *settings) {
		if n < math.MinInt32 || n > math.MaxInt32 {
			s.refuse("the priority %d does not fit in 32 bits", n)
		}
		s.priority = n
	}
}

// Delay lets the job wait for this long before its first run, counted from when the job is
// made, by the clock of this program. It replaces an [At]. The default is 0, which starts
// the job as soon as a worker has room for it.
//
// A negative delay is an error. For a time that may have passed already, use At.
func Delay(d time.Duration) Option {
	return func(s *settings) {
		s.notNegative("delay", d)
		s.delay, s.at = d, time.Time{}
	}
}

// At lets the job wait until t before its first run. It replaces a [Delay]. If t has passed, the
// job starts as soon as a worker has room for it.
//
// The zero time is an error. To undo the At of a task, use Delay(0).
func At(t time.Time) Option {
	return func(s *settings) {
		if t.IsZero() {
			s.refuse("the time to start at is not set")
		}
		if !storableTime(t) {
			s.refuse("the time to start at cannot be stored (year %d)", t.Year())
		}
		s.at, s.delay = t, 0
	}
}

// MaxAttempts is how many runs the job may have in all, the first included. The default is 3.
// Zero allows one run, like 1. The number cannot be negative, and has to fit in 32 bits.
func MaxAttempts(n int) Option {
	return func(s *settings) {
		if n < 0 || n > math.MaxInt32 {
			s.refuse("the number of attempts is %d; it must be from 0 to %d", n, math.MaxInt32)
		}
		s.maxAttempts = n
	}
}

// Timeout is how long one run may take. The default is 30 seconds, and 0 means no limit. See
// [Handler] for what happens at the limit.
func Timeout(d time.Duration) Option {
	return func(s *settings) {
		s.notNegative("timeout", d)
		s.timeout = d
	}
}

// BackoffKind says how the delay before another run grows. The default is [BackoffExponential].
// Only the three kinds that are defined here are allowed.
func BackoffKind(kind Backoff) Option {
	return func(s *settings) {
		if kind != BackoffFixed && kind != BackoffLinear && kind != BackoffExponential {
			s.refuse("there is no backoff %q", kind)
		}
		s.backoff = kind
	}
}

// BackoffBase is the delay that the backoff starts from. The default is 1 second. With 0, a job
// that failed runs again at once.
func BackoffBase(d time.Duration) Option {
	return func(s *settings) {
		s.notNegative("backoff base", d)
		s.base = &d
	}
}

// BackoffCap is the longest delay between two runs, before jitter. The default is 5 minutes.
func BackoffCap(d time.Duration) Option {
	return func(s *settings) {
		s.notNegative("backoff cap", d)
		s.limit = &d
	}
}

// BackoffJitter says whether each delay is moved by up to 25% either way, at random, so that jobs
// that failed together do not all come back together. The default is true.
func BackoffJitter(on bool) Option {
	return func(s *settings) { s.jitter = &on }
}

// job makes a job from the settings, without checking it.
func (s *settings) job(name string, payload []byte) *Job {
	job := NewJob(name, payload)
	if s.queue != "" {
		job.Queue = s.queue
	}
	job.Priority = float64(s.priority)
	job.MaxAttempts = s.maxAttempts
	job.Timeout = s.timeout
	job.Backoff = s.backoff
	// The pointers in s can belong to a task, and the job to somebody who changes it.
	job.BackoffBase, job.BackoffCap, job.BackoffJitter = clone(s.base), clone(s.limit), clone(s.jitter)

	now := time.Now()
	due := s.at
	if s.delay > 0 {
		due = now.Add(s.delay)
	}
	if !due.IsZero() {
		job.RunAt = wholeMillisUp(due)
		if job.RunAt.After(now) {
			job.Status = StatusScheduled
		}
	}
	return job
}

// wholeMillisUp rounds up, so that no job is due too early.
func wholeMillisUp(t time.Time) time.Time {
	whole := time.UnixMilli(t.UnixMilli()).UTC()
	if whole.Before(t) {
		whole = whole.Add(time.Millisecond)
	}
	return whole
}
