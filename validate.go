package exyron

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"time"
	"unicode/utf8"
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
		return fmt.Errorf("%w: the Redis keys of a queue named %q would be those of a %s", ErrInvalidQueue, name, name)
	}
	return nil
}

// checkQueueName is CheckQueue for a name that somebody chose, which cannot be empty.
func checkQueueName(name string) error {
	if name == "" {
		return fmt.Errorf("%w: it is empty", ErrInvalidQueue)
	}
	return CheckQueue(name)
}

// CheckResult returns an [ErrInvalidJob] for a nonempty result that is not valid
// JSON in UTF-8. A store calls it before completing a claim.
func CheckResult(result json.RawMessage) error {
	if len(result) > 0 && !isJSON(result) {
		return fmt.Errorf("%w: the result is not valid JSON in UTF-8", ErrInvalidJob)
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
// CreatedAt, a Priority or SchemaVersion that is no finite number, JSON that is not
// valid, a Meta that is not an object, any text that is not UTF-8, and a time that a
// JavaScript Date cannot hold.
func (j *Job) Validate() error {
	if err := CheckQueue(j.Queue); err != nil {
		return err
	}
	meta := bytes.TrimLeft(j.Meta, " \t\r\n")
	switch {
	case j.ID == "":
		return fmt.Errorf("%w: the id is empty", ErrInvalidJob)
	case j.Queue == "", j.Name == "":
		return fmt.Errorf("%w: job %q has no queue or no name", ErrInvalidJob, j.ID)
	case j.Status != StatusPending && j.Status != StatusScheduled:
		return fmt.Errorf("%w: job %q has the status %q; a new job is pending or scheduled", ErrInvalidJob, j.ID, j.Status)
	case j.CreatedAt.IsZero():
		return fmt.Errorf("%w: job %q has no CreatedAt", ErrInvalidJob, j.ID)
	case !isFinite(j.Priority), j.SchemaVersion != nil && !isFinite(*j.SchemaVersion):
		return fmt.Errorf("%w: job %q has a Priority or SchemaVersion that is no finite number", ErrInvalidJob, j.ID)
	case len(j.Payload) == 0:
		return fmt.Errorf("%w: job %q has no payload; use null for none", ErrInvalidJob, j.ID)
	case j.MaxAttempts < 0:
		return fmt.Errorf("%w: job %q has a negative MaxAttempts (%d)", ErrInvalidJob, j.ID, j.MaxAttempts)
	case !isJSON(j.Payload):
		return fmt.Errorf("%w: the payload of job %q is not valid JSON", ErrInvalidJob, j.ID)
	}
	if err := CheckResult(j.Result); err != nil {
		return fmt.Errorf("job %q: %w", j.ID, err)
	}
	if len(j.Meta) > 0 && (!isJSON(j.Meta) || meta[0] != '{') {
		return fmt.Errorf("%w: the meta of job %q is not a JSON object", ErrInvalidJob, j.ID)
	}
	if name := j.notUTF8(); name != "" {
		return fmt.Errorf("%w: the %s of job %q is not UTF-8", ErrInvalidJob, name, j.ID)
	}
	for _, t := range []time.Time{j.RunAt, j.Deadline, j.CreatedAt, j.StartedAt, j.CompletedAt} {
		if !storableTime(t) {
			return fmt.Errorf("%w: job %q has a time that cannot be stored (year %d)", ErrInvalidJob, j.ID, t.Year())
		}
	}
	return nil
}

func storableTime(t time.Time) bool {
	return !t.Before(time.UnixMilli(-maxTime)) && !t.After(time.UnixMilli(maxTime))
}

// notUTF8 returns the name of a text that is not UTF-8, or nothing if there is none. JSON
// has no form for such a text: it would be stored with other characters in it.
func (j *Job) notUTF8() string {
	failure := j.Error
	if failure == nil {
		failure = &JobError{}
	}
	for _, text := range []struct {
		name  string
		value *string
	}{
		{"ID", &j.ID},
		{"Queue", &j.Queue},
		{"Name", &j.Name},
		{"Status", (*string)(&j.Status)},
		{"Backoff", (*string)(&j.Backoff)},
		{"Cron", j.Cron},
		{"TenantID", j.TenantID},
		{"IdempotencyKey", j.IdempotencyKey},
		{"WorkflowID", j.WorkflowID},
		{"StepID", j.StepID},
		{"ParentJobID", j.ParentJobID},
		{"TraceID", j.TraceID},
		{"SpanID", j.SpanID},
		{"Error.Message", &failure.Message},
		{"Error.Code", failure.Code},
		{"Error.Category", failure.Category},
		{"Error.Stack", failure.Stack},
	} {
		if text.value != nil && !utf8.ValidString(*text.value) {
			return text.name
		}
	}
	return ""
}

func isFinite(f float64) bool { return !math.IsNaN(f) && !math.IsInf(f, 0) }

// isJSON reports whether text is JSON in UTF-8. encoding/json lets other bytes pass.
func isJSON(text []byte) bool { return utf8.Valid(text) && json.Valid(text) }
