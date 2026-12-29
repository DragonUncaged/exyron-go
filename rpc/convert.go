package rpc

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"time"

	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/DragonUncaged/exyron-go"
	"github.com/DragonUncaged/exyron-go/rpc/queuev1"
)

// refusal says which field of a job of the request cannot be used, and why. The field is counted
// from the job, such as "options.timeout", and is empty if it is the job as a whole.
type refusal struct {
	field string
	err   error
}

// under returns the name of the field as the caller knows it, below the place of the job in the
// request, such as "job" or "jobs[2]".
func (r *refusal) under(place string) string {
	if r.field == "" {
		return place
	}
	return place + "." + r.field
}

// part is one field of a job of the request, as the library takes it: as an option of the task,
// or as a change of the job that the task has made.
type part struct {
	field  string
	option exyron.Option
	set    func(*exyron.Job)
}

// build makes the job that a request describes. Nothing is stored yet.
//
// Whether a value can be used is for the library to say, with the checks that a Go program meets
// too: those of the options, and [exyron.Job.Validate]. This function only finds out which field
// a refusal is about. The values that it refuses itself are those that Go cannot hold: a time or
// a duration outside of what the type has, and a kind of backoff without a name.
func build(in *queuev1.NewJob) (*exyron.Job, *refusal) {
	if in == nil {
		return nil, &refusal{err: errors.New("there is no job")}
	}
	parts, wrong := partsOf(in)
	if wrong != nil {
		return nil, wrong
	}
	var options []exyron.Option
	for _, p := range parts {
		if p.option != nil {
			options = append(options, p.option)
		}
	}
	// The options are those of the task, and not of the job, so that the name is judged as with
	// a task of a Go program: a name that no queue may have is right if the job has a queue.
	job, err := exyron.NewTask[exyron.None, exyron.None](in.GetName(), options...).NewJob(exyron.None{})
	if err != nil {
		return nil, &refusal{field: wrongOption(in, parts), err: err}
	}
	made := *job
	for _, p := range parts {
		if p.set != nil {
			p.set(job)
		}
	}
	if err := job.Validate(); err != nil {
		return nil, &refusal{field: wrongChange(&made, parts), err: err}
	}
	return job, nil
}

// wrongOption finds the field because of which the task made no job. Each option is tried alone,
// with a name that no check refuses. If none is refused, it is the name of the job: it is empty,
// or it is the name of the queue too, and no queue may have it.
func wrongOption(in *queuev1.NewJob, parts []part) string {
	if in.GetName() != "" {
		for _, p := range parts {
			if p.option == nil {
				continue
			}
			if _, err := exyron.NewTask[exyron.None, exyron.None]("probe", p.option).NewJob(exyron.None{}); err != nil {
				return p.field
			}
		}
	}
	return "name"
}

// wrongChange finds the field because of which the job, which was right as the task made it, is
// refused. Each change is tried alone. If none is refused alone, no single field is at fault.
func wrongChange(made *exyron.Job, parts []part) string {
	for _, p := range parts {
		if p.set == nil {
			continue
		}
		probe := *made
		p.set(&probe)
		if probe.Validate() != nil {
			return p.field
		}
	}
	return ""
}

// partsOf returns the fields of a job of the request that are set, in the order of the
// definition.
func partsOf(in *queuev1.NewJob) ([]part, *refusal) {
	var parts []part
	option := func(field string, o exyron.Option) { parts = append(parts, part{field: field, option: o}) }
	set := func(field string, f func(*exyron.Job)) { parts = append(parts, part{field: field, set: f}) }

	if payload := in.GetPayloadJson(); len(payload) > 0 {
		set("payload_json", func(job *exyron.Job) { job.Payload = json.RawMessage(payload) })
	}
	if id := in.GetId(); id != "" {
		set("id", func(job *exyron.Job) { job.ID = id })
	}
	o := in.GetOptions()
	if o == nil {
		return parts, nil
	}
	if queue := o.GetQueue(); queue != "" {
		option("options.queue", exyron.Queue(queue))
	}
	if priority := o.GetPriority(); priority != 0 {
		option("options.priority", exyron.Priority(int(priority)))
	}
	if o.MaxAttempts != nil {
		option("options.max_attempts", exyron.MaxAttempts(int(o.GetMaxAttempts())))
	}
	switch start := o.GetStart().(type) {
	case *queuev1.EnqueueOptions_Delay:
		delay, err := duration(start.Delay)
		if err != nil {
			return nil, &refusal{field: "options.delay", err: err}
		}
		option("options.delay", exyron.Delay(delay))
	case *queuev1.EnqueueOptions_RunAt:
		at, err := moment(start.RunAt)
		if err != nil {
			return nil, &refusal{field: "options.run_at", err: err}
		}
		option("options.run_at", exyron.At(at))
	}
	if o.GetTimeout() != nil {
		timeout, err := duration(o.GetTimeout())
		if err != nil {
			return nil, &refusal{field: "options.timeout", err: err}
		}
		option("options.timeout", exyron.Timeout(timeout))
	}
	if wrong := backoffParts(o.GetBackoff(), option); wrong != nil {
		return nil, wrong
	}
	if o.GetDeadline() != nil {
		deadline, err := moment(o.GetDeadline())
		if err != nil {
			return nil, &refusal{field: "options.deadline", err: err}
		}
		set("options.deadline", func(job *exyron.Job) { job.Deadline = deadline.Truncate(time.Millisecond) })
	}
	if meta := o.GetMetaJson(); len(meta) > 0 {
		set("options.meta_json", func(job *exyron.Job) { job.Meta = json.RawMessage(meta) })
	}
	if o.TenantId != nil {
		set("options.tenant_id", func(job *exyron.Job) { job.TenantID = new(o.GetTenantId()) })
	}
	if o.IdempotencyKey != nil {
		set("options.idempotency_key", func(job *exyron.Job) { job.IdempotencyKey = new(o.GetIdempotencyKey()) })
	}
	return parts, nil
}

// backoffParts adds the parts of a backoff that are set.
func backoffParts(b *queuev1.Backoff, option func(field string, o exyron.Option)) *refusal {
	if b == nil {
		return nil
	}
	switch b.GetKind() {
	case queuev1.BackoffKind_BACKOFF_KIND_UNSPECIFIED:
	case queuev1.BackoffKind_BACKOFF_KIND_FIXED:
		option("options.backoff.kind", exyron.BackoffKind(exyron.BackoffFixed))
	case queuev1.BackoffKind_BACKOFF_KIND_LINEAR:
		option("options.backoff.kind", exyron.BackoffKind(exyron.BackoffLinear))
	case queuev1.BackoffKind_BACKOFF_KIND_EXPONENTIAL:
		option("options.backoff.kind", exyron.BackoffKind(exyron.BackoffExponential))
	default:
		return &refusal{field: "options.backoff.kind", err: fmt.Errorf("there is no kind of backoff with the number %d", b.GetKind())}
	}
	if b.GetBase() != nil {
		base, err := duration(b.GetBase())
		if err != nil {
			return &refusal{field: "options.backoff.base", err: err}
		}
		option("options.backoff.base", exyron.BackoffBase(base))
	}
	if b.GetCap() != nil {
		limit, err := duration(b.GetCap())
		if err != nil {
			return &refusal{field: "options.backoff.cap", err: err}
		}
		option("options.backoff.cap", exyron.BackoffCap(limit))
	}
	if b.Jitter != nil {
		option("options.backoff.jitter", exyron.BackoffJitter(b.GetJitter()))
	}
	return nil
}

// duration returns a duration of the request as Go has it. It refuses one that is not well made,
// and one that a time.Duration cannot hold, which has room for about 292 years.
func duration(d *durationpb.Duration) (time.Duration, error) {
	if err := d.CheckValid(); err != nil {
		return 0, fmt.Errorf("the duration cannot be used: %w", err)
	}
	const most = math.MaxInt64 / int64(time.Second)
	if seconds := d.GetSeconds(); seconds >= most || seconds <= -most {
		return 0, fmt.Errorf("the duration of %d seconds is too long; the longest has about 292 years", seconds)
	}
	return d.AsDuration(), nil
}

// moment returns a time of the request as Go has it. It refuses one that is not well made, which
// includes a year before 1 and after 9999.
func moment(t *timestamppb.Timestamp) (time.Time, error) {
	if err := t.CheckValid(); err != nil {
		return time.Time{}, fmt.Errorf("the time cannot be used: %w", err)
	}
	return t.AsTime(), nil
}

// jobOf returns a job of the store as the service sends it.
func jobOf(job *exyron.Job) *queuev1.Job {
	out := &queuev1.Job{
		Id:             job.ID,
		Queue:          job.Queue,
		Name:           job.Name,
		PayloadJson:    job.Payload,
		Status:         statusOf(job.Status),
		Priority:       job.Priority,
		Attempt:        int64(job.Attempt),
		MaxAttempts:    int64(job.MaxAttempts),
		Backoff:        backoffOf(job),
		Timeout:        durationpb.New(job.Timeout),
		RunAt:          timeOf(job.RunAt),
		Deadline:       timeOf(job.Deadline),
		ResultJson:     resultOf(job),
		MetaJson:       job.Meta,
		TenantId:       job.TenantID,
		IdempotencyKey: job.IdempotencyKey,
		CreatedAt:      timeOf(job.CreatedAt),
		StartedAt:      timeOf(job.StartedAt),
		CompletedAt:    timeOf(job.CompletedAt),
		Cron:           job.Cron,
		SchemaVersion:  job.SchemaVersion,
		WorkflowId:     job.WorkflowID,
		StepId:         job.StepID,
		ParentJobId:    job.ParentJobID,
		TraceId:        job.TraceID,
		SpanId:         job.SpanID,
	}
	if job.Error != nil {
		out.Error = &queuev1.JobError{
			Message:   job.Error.Message,
			Code:      job.Error.Code,
			Category:  job.Error.Category,
			Retryable: job.Error.Retryable,
		}
	}
	return out
}

// resultOf returns the result of a job, or nil if it has none.
func resultOf(job *exyron.Job) []byte {
	if len(job.Result) == 0 {
		return nil
	}
	return job.Result
}

// timeOf returns a time of a job, or nil if the job has none.
func timeOf(t time.Time) *timestamppb.Timestamp {
	if t.IsZero() {
		return nil
	}
	return timestamppb.New(t)
}

// statusOf returns the status of a job as the service names it.
func statusOf(s exyron.Status) queuev1.JobStatus {
	switch s {
	case exyron.StatusPending:
		return queuev1.JobStatus_JOB_STATUS_PENDING
	case exyron.StatusScheduled:
		return queuev1.JobStatus_JOB_STATUS_SCHEDULED
	case exyron.StatusActive:
		return queuev1.JobStatus_JOB_STATUS_ACTIVE
	case exyron.StatusCompleted:
		return queuev1.JobStatus_JOB_STATUS_COMPLETED
	case exyron.StatusFailed:
		return queuev1.JobStatus_JOB_STATUS_FAILED
	case exyron.StatusDead:
		return queuev1.JobStatus_JOB_STATUS_DEAD
	default:
		return queuev1.JobStatus_JOB_STATUS_UNSPECIFIED
	}
}

// backoffOf returns the backoff of a job. A kind that the library has no name for is one that
// it runs as exponential.
func backoffOf(job *exyron.Job) *queuev1.Backoff {
	out := &queuev1.Backoff{Kind: queuev1.BackoffKind_BACKOFF_KIND_EXPONENTIAL, Jitter: job.BackoffJitter}
	switch job.Backoff {
	case exyron.BackoffFixed:
		out.Kind = queuev1.BackoffKind_BACKOFF_KIND_FIXED
	case exyron.BackoffLinear:
		out.Kind = queuev1.BackoffKind_BACKOFF_KIND_LINEAR
	case exyron.BackoffExponential:
	}
	if job.BackoffBase != nil {
		out.Base = durationpb.New(*job.BackoffBase)
	}
	if job.BackoffCap != nil {
		out.Cap = durationpb.New(*job.BackoffCap)
	}
	return out
}
