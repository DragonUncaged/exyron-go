package exyron

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"time"
	"unicode/utf8"

	"github.com/DragonUncaged/exyron-go/internal/fault"
)

var (
	// ErrInvalidJob is the error for a job that no store may add, for an invalid result, and
	// for a payload that does not fit the input of a [Task].
	ErrInvalidJob = errors.New("invalid job")
	// ErrInvalidQueue is the error for a name that no queue may have.
	ErrInvalidQueue = errors.New("invalid queue name")
)

// The furthest times that a JavaScript Date can hold, in milliseconds from 1970.
const maxTime = 8_640_000_000_000_000

// CheckQueue returns an ErrInvalidQueue for a name that no queue may have. A store
// calls it before it claims from a queue, pauses it or recovers its jobs.
func CheckQueue(name string) error {
	if name == "job" || name == "lock" {
		return fault.New(ErrInvalidQueue, "the Redis keys of a queue named %q would be those of a %s", name, name)
	}
	return nil
}

// checkQueueName is CheckQueue for a name that somebody chose, which cannot be empty.
func checkQueueName(name string) error {
	if name == "" {
		return fault.New(ErrInvalidQueue, "it is empty")
	}
	return CheckQueue(name)
}

// CheckResult returns an [ErrInvalidJob] for a nonempty result that is not valid
// JSON in UTF-8. A store calls it before completing a claim.
func CheckResult(result json.RawMessage) error {
	if len(result) > 0 && !isJSON(result) {
		return fault.New(ErrInvalidJob, "the result is not valid JSON in UTF-8")
	}
	return nil
}

// Validate returns an ErrInvalidQueue or an ErrInvalidJob if the job may not be
// added. [Client.Enqueue] and every store call it before anything is written. A job from
// [Task.NewJob] or [NewJob] passes, so start from one.
//
// It refuses a queue that CheckQueue refuses, an empty id, a missing payload and a
// negative MaxAttempts. It also refuses what a job that was built by hand can get
// wrong: an empty queue or name, a status that is neither pending nor scheduled, no
// CreatedAt, a Priority that is not whole or does not fit in 32 bits, a SchemaVersion
// that is no finite number, JSON that is not valid, a Meta that is not an object, any
// text that is not UTF-8, and a time that a JavaScript Date cannot hold.
func (j *Job) Validate() error {
	if err := CheckQueue(j.Queue); err != nil {
		return err
	}
	meta := bytes.TrimLeft(j.Meta, " \t\r\n")
	switch {
	case j.ID == "":
		return fault.New(ErrInvalidJob, "the id is empty")
	case j.Queue == "", j.Name == "":
		return j.invalid("has no queue or no name")
	case j.Status != StatusPending && j.Status != StatusScheduled:
		return j.invalid("has the status %q; a new job is pending or scheduled", j.Status)
	case j.CreatedAt.IsZero():
		return j.invalid("has no CreatedAt")
	case !isPriority(j.Priority):
		return j.invalid("has the Priority %v; it must be a whole number from %d to %d", j.Priority, math.MinInt32, math.MaxInt32)
	case j.SchemaVersion != nil && !isFinite(*j.SchemaVersion):
		return j.invalid("has a SchemaVersion that is no finite number")
	case len(j.Payload) == 0:
		return j.invalid("has no payload; use null for none")
	case j.MaxAttempts < 0:
		return j.invalid("has a negative MaxAttempts (%d)", j.MaxAttempts)
	case !isJSON(j.Payload):
		return fault.New(ErrInvalidJob, "the payload of job %q is not valid JSON", j.ID)
	}
	if err := CheckResult(j.Result); err != nil {
		return fmt.Errorf("job %q: %w", j.ID, err)
	}
	if len(j.Meta) > 0 && (!isJSON(j.Meta) || meta[0] != '{') {
		return fault.New(ErrInvalidJob, "the meta of job %q is not a JSON object", j.ID)
	}
	if name := j.notUTF8(); name != "" {
		return fault.New(ErrInvalidJob, "the %s of job %q is not UTF-8", name, j.ID)
	}
	for _, t := range []time.Time{j.RunAt, j.Deadline, j.CreatedAt, j.StartedAt, j.CompletedAt} {
		if !storableTime(t) {
			return j.invalid("has a time that cannot be stored (year %d)", t.Year())
		}
	}
	return nil
}

// invalid returns an ErrInvalidJob whose text goes on after the word job and the id.
func (j *Job) invalid(format string, args ...any) error {
	return fault.New(ErrInvalidJob, "job %q %w", j.ID, fmt.Errorf(format, args...))
}

func storableTime(t time.Time) bool {
	return !t.Before(time.UnixMilli(-maxTime)) && !t.After(time.UnixMilli(maxTime))
}

// notUTF8 returns the name of a text that is not UTF-8, or nothing if there is none. JSON
// has no form for such a text: it would be stored with other characters in it.
func (j *Job) notUTF8() string {
	var failure JobError
	if j.Error != nil {
		failure = *j.Error
	}
	// Texts and not pointers to them, so that the list needs no memory of its own.
	for _, text := range [...]struct{ name, value string }{
		{"ID", j.ID},
		{"Queue", j.Queue},
		{"Name", j.Name},
		{"Status", string(j.Status)},
		{"Backoff", string(j.Backoff)},
		{"Cron", textOf(j.Cron)},
		{"TenantID", textOf(j.TenantID)},
		{"IdempotencyKey", textOf(j.IdempotencyKey)},
		{"WorkflowID", textOf(j.WorkflowID)},
		{"StepID", textOf(j.StepID)},
		{"ParentJobID", textOf(j.ParentJobID)},
		{"TraceID", textOf(j.TraceID)},
		{"SpanID", textOf(j.SpanID)},
		{"Error.Message", failure.Message},
		{"Error.Code", textOf(failure.Code)},
		{"Error.Category", textOf(failure.Category)},
		{"Error.Stack", textOf(failure.Stack)},
	} {
		if !utf8.ValidString(text.value) {
			return text.name
		}
	}
	return ""
}

// textOf returns the text that p points to, or none.
func textOf(p *string) string {
	if p == nil {
		return ""
	}
	return *p
}

// isPriority reports whether f is a whole number that fits in 32 bits. NaN is none.
func isPriority(f float64) bool {
	return f == math.Trunc(f) && f >= math.MinInt32 && f <= math.MaxInt32
}

func isFinite(f float64) bool { return !math.IsNaN(f) && !math.IsInf(f, 0) }

// isJSON reports whether text is JSON in UTF-8. encoding/json lets other bytes pass.
func isJSON(text []byte) bool { return utf8.Valid(text) && json.Valid(text) }
