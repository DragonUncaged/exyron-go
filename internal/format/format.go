// Package format turns jobs into their stored form on Redis and back, as
// spec/FORMAT.md describes it. Programs in other languages read what it writes, so
// it follows that text, and the Node version where the text leaves something open.
package format

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strconv"
	"time"

	exyron "github.com/DragonUncaged/exyron-go"
	"github.com/DragonUncaged/exyron-go/internal/fault"
	"github.com/DragonUncaged/exyron-go/internal/millis"
)

// packed is the _ext field: a JSON object with the fields that are seldom read.
type packed struct {
	TenantID       *string          `json:"tenant_id,omitempty"`
	IdempotencyKey *string          `json:"idempotency_key,omitempty"`
	SchemaVersion  *number          `json:"schema_version,omitempty"`
	Backoff        exyron.Backoff   `json:"backoff"`
	BackoffBase    *int64           `json:"backoff_base,omitempty"`
	BackoffCap     *int64           `json:"backoff_cap,omitempty"`
	BackoffJitter  *bool            `json:"backoff_jitter,omitempty"`
	Timeout        int64            `json:"timeout"`
	WorkflowID     *string          `json:"workflow_id,omitempty"`
	StepID         *string          `json:"step_id,omitempty"`
	ParentJobID    *string          `json:"parent_job_id,omitempty"`
	TraceID        *string          `json:"trace_id,omitempty"`
	SpanID         *string          `json:"span_id,omitempty"`
	RunAt          string           `json:"run_at,omitempty"`
	Cron           *string          `json:"cron,omitempty"`
	Deadline       string           `json:"deadline,omitempty"`
	Result         json.RawMessage  `json:"result,omitempty"`
	Error          *exyron.JobError `json:"error,omitempty"`
	Meta           json.RawMessage  `json:"meta"`
}

// Encode returns the hash of a new job as field, value, field, value and so on, in
// the form in which the scripts that add jobs take it. The fields and their order are
// the same for every job. It returns the error of [exyron.Job.Validate] for a job that
// may not be added, and an ErrInvalidJob for one whose Meta or Result is nested so deep
// that it could not be read back.
func Encode(job *exyron.Job) ([]string, error) {
	if err := job.Validate(); err != nil {
		return nil, err
	}
	ext, err := pack(job)
	if err != nil {
		return nil, fault.New(exyron.ErrInvalidJob, "job %q: %w", job.ID, err)
	}
	return []string{
		"id", job.ID,
		"queue", job.Queue,
		"name", job.Name,
		"payload", string(job.Payload),
		"status", string(job.Status),
		"priority", formatNumber(job.Priority),
		"attempt", strconv.Itoa(job.Attempt),
		"max_retries", strconv.Itoa(job.MaxAttempts),
		"completion_token", "",
		"created_at", formatTime(job.CreatedAt),
		"started_at", formatTime(job.StartedAt),
		"completed_at", formatTime(job.CompletedAt),
		"_ext", ext,
	}, nil
}

func pack(job *exyron.Job) (string, error) {
	ext := packed{
		TenantID:       job.TenantID,
		IdempotencyKey: job.IdempotencyKey,
		SchemaVersion:  (*number)(job.SchemaVersion),
		Backoff:        job.Backoff,
		BackoffBase:    wholeMillis(job.BackoffBase),
		BackoffCap:     wholeMillis(job.BackoffCap),
		BackoffJitter:  job.BackoffJitter,
		Timeout:        millis.Whole(job.Timeout),
		WorkflowID:     job.WorkflowID,
		StepID:         job.StepID,
		ParentJobID:    job.ParentJobID,
		TraceID:        job.TraceID,
		SpanID:         job.SpanID,
		RunAt:          formatTime(job.RunAt),
		Cron:           job.Cron,
		Deadline:       formatTime(job.Deadline),
		Error:          job.Error,
		Meta:           job.Meta,
	}
	if ext.Backoff == "" {
		ext.Backoff = exyron.BackoffExponential
	}
	if len(ext.Meta) == 0 {
		ext.Meta = json.RawMessage("{}")
	}
	// A new job with a result of null has none. Only a completion can store null.
	if string(bytes.TrimSpace(job.Result)) != "null" {
		ext.Result = job.Result
	}

	var text bytes.Buffer
	text.Grow(256) // enough for most jobs
	encoder := json.NewEncoder(&text)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(ext); err != nil {
		return "", err
	}
	if !valid(text.Bytes()) {
		return "", fmt.Errorf("its fields are nested deeper than %d levels", maxDepth)
	}
	return string(bytes.TrimSuffix(text.Bytes(), []byte("\n"))), nil
}

func wholeMillis(d *time.Duration) *int64 {
	if d == nil {
		return nil
	}
	return new(millis.Whole(*d))
}
