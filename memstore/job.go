package memstore

import (
	"bytes"
	"encoding/json"
	"slices"
	"time"

	exyron "github.com/DragonUncaged/exyron-go"
	"github.com/DragonUncaged/exyron-go/internal/millis"
)

// stored returns a job as it is read back from any store: what is not set has its default,
// times and durations are in milliseconds, and nothing is shared with the caller.
func stored(job *exyron.Job) exyron.Job {
	j := *clone(job)
	j.Status = exyron.StatusPending
	if j.Backoff != exyron.BackoffFixed && j.Backoff != exyron.BackoffLinear {
		j.Backoff = exyron.BackoffExponential
	}
	if len(j.Meta) == 0 {
		j.Meta = json.RawMessage("{}")
	}
	// A new job with a result of null has none. Only a completion can store null.
	if result := bytes.TrimSpace(j.Result); len(result) == 0 || string(result) == "null" {
		j.Result = nil
	}
	j.Timeout = wholeMillis(j.Timeout)
	if j.BackoffBase != nil {
		*j.BackoffBase = wholeMillis(*j.BackoffBase)
	}
	if j.BackoffCap != nil {
		*j.BackoffCap = wholeMillis(*j.BackoffCap)
	}
	for _, t := range []*time.Time{&j.RunAt, &j.Deadline, &j.CreatedAt, &j.StartedAt, &j.CompletedAt} {
		*t = toMillis(*t)
	}
	return j
}

// clone returns a copy that shares nothing with job that can be changed.
func clone(job *exyron.Job) *exyron.Job {
	j := *job
	j.Payload = slices.Clone(job.Payload)
	j.Result = slices.Clone(job.Result)
	j.Meta = slices.Clone(job.Meta)
	j.BackoffBase = clonePointer(job.BackoffBase)
	j.BackoffCap = clonePointer(job.BackoffCap)
	j.BackoffJitter = clonePointer(job.BackoffJitter)
	j.Cron = clonePointer(job.Cron)
	j.SchemaVersion = clonePointer(job.SchemaVersion)
	j.TenantID = clonePointer(job.TenantID)
	j.IdempotencyKey = clonePointer(job.IdempotencyKey)
	j.WorkflowID = clonePointer(job.WorkflowID)
	j.StepID = clonePointer(job.StepID)
	j.ParentJobID = clonePointer(job.ParentJobID)
	j.TraceID = clonePointer(job.TraceID)
	j.SpanID = clonePointer(job.SpanID)
	if j.Error = clonePointer(job.Error); j.Error != nil {
		j.Error.Code = clonePointer(job.Error.Code)
		j.Error.Stack = clonePointer(job.Error.Stack)
		j.Error.Category = clonePointer(job.Error.Category)
	}
	return &j
}

func clonePointer[T any](p *T) *T {
	if p == nil {
		return nil
	}
	return new(*p)
}

func wholeMillis(d time.Duration) time.Duration {
	return millis.Duration(float64(millis.Whole(d)))
}

// toMillis returns t in UTC and cuts what is below a millisecond. The zero time stays.
func toMillis(t time.Time) time.Time {
	if t.IsZero() {
		return time.Time{}
	}
	return time.UnixMilli(t.UnixMilli()).UTC()
}

// toMillisUp is like toMillis, but rounds up. It is for the RunAt of a job that waits for it, so
// that the job is not handed out too early.
func toMillisUp(t time.Time) time.Time {
	cut := toMillis(t)
	if cut.Before(t) {
		cut = cut.Add(time.Millisecond)
	}
	return cut
}
