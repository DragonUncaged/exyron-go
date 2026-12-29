package rpc

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/DragonUncaged/exyron-go"
	"github.com/DragonUncaged/exyron-go/memstore"
	"github.com/DragonUncaged/exyron-go/rpc/queuev1"
)

func TestEnqueueStoresEveryField(t *testing.T) {
	b := start(t, nil)
	ctx := as(within(t), "all")
	deadline := time.Date(2031, 5, 6, 7, 8, 9, 123_456_789, time.UTC)
	before := time.Now()
	response, err := b.client.Enqueue(ctx, &queuev1.EnqueueRequest{Job: &queuev1.NewJob{
		Name:        "send",
		PayloadJson: []byte(`{"to":"Ada"}`),
		Id:          "job-1",
		Options: &queuev1.EnqueueOptions{
			Queue:       "mail",
			Priority:    -7,
			MaxAttempts: new(int32(5)),
			Start:       &queuev1.EnqueueOptions_Delay{Delay: durationpb.New(time.Hour)},
			Timeout:     durationpb.New(90 * time.Second),
			Backoff: &queuev1.Backoff{
				Kind:   queuev1.BackoffKind_BACKOFF_KIND_LINEAR,
				Base:   durationpb.New(2 * time.Second),
				Cap:    durationpb.New(time.Minute),
				Jitter: new(false),
			},
			Deadline:       timestamppb.New(deadline),
			MetaJson:       []byte(`{"from":"a test"}`),
			TenantId:       new("acme"),
			IdempotencyKey: new("key-1"),
		},
	}})
	if err != nil {
		t.Fatal(err)
	}
	if response.GetJobId() != "job-1" {
		t.Errorf("the id of the job is %q, want that of the request", response.GetJobId())
	}

	job := b.stored("job-1")
	due := job.RunAt
	if due.Before(before.Add(time.Hour)) || due.After(time.Now().Add(time.Hour+time.Second)) {
		t.Errorf("the job is due at %v, want an hour after %v", due, before)
	}
	want := &exyron.Job{
		ID:             "job-1",
		Queue:          "mail",
		Name:           "send",
		Payload:        json.RawMessage(`{"to":"Ada"}`),
		Status:         exyron.StatusScheduled,
		Priority:       -7,
		Attempt:        1,
		MaxAttempts:    5,
		Backoff:        exyron.BackoffLinear,
		BackoffBase:    new(2 * time.Second),
		BackoffCap:     new(time.Minute),
		BackoffJitter:  new(false),
		Timeout:        90 * time.Second,
		RunAt:          due,
		Deadline:       deadline.Truncate(time.Millisecond),
		Meta:           json.RawMessage(`{"from":"a test"}`),
		TenantID:       new("acme"),
		IdempotencyKey: new("key-1"),
		CreatedAt:      job.CreatedAt,
	}
	if got, wanted := fmt.Sprintf("%+v", describe(job)), fmt.Sprintf("%+v", describe(want)); got != wanted {
		t.Errorf("the store has the job\n%s\nwant\n%s", got, wanted)
	}

	read, err := b.client.GetJob(ctx, &queuev1.GetJobRequest{JobId: "job-1"})
	if err != nil {
		t.Fatal(err)
	}
	wantRead := &queuev1.Job{
		Id:          "job-1",
		Queue:       "mail",
		Name:        "send",
		PayloadJson: []byte(`{"to":"Ada"}`),
		Status:      queuev1.JobStatus_JOB_STATUS_SCHEDULED,
		Priority:    -7,
		Attempt:     1,
		MaxAttempts: 5,
		Backoff: &queuev1.Backoff{
			Kind:   queuev1.BackoffKind_BACKOFF_KIND_LINEAR,
			Base:   durationpb.New(2 * time.Second),
			Cap:    durationpb.New(time.Minute),
			Jitter: new(false),
		},
		Timeout:        durationpb.New(90 * time.Second),
		RunAt:          timestamppb.New(due),
		Deadline:       timestamppb.New(deadline.Truncate(time.Millisecond)),
		MetaJson:       []byte(`{"from":"a test"}`),
		TenantId:       new("acme"),
		IdempotencyKey: new("key-1"),
		CreatedAt:      timestamppb.New(job.CreatedAt),
	}
	if !proto.Equal(read.GetJob(), wantRead) {
		t.Errorf("GetJob returned\n%v\nwant\n%v", read.GetJob(), wantRead)
	}
}

// describe returns a job with what its pointers point to, so that two jobs can be compared as
// text.
func describe(job *exyron.Job) map[string]any {
	text := func(p *string) any {
		if p == nil {
			return nil
		}
		return *p
	}
	span := func(p *time.Duration) any {
		if p == nil {
			return nil
		}
		return *p
	}
	var jitter any
	if job.BackoffJitter != nil {
		jitter = *job.BackoffJitter
	}
	at := func(t time.Time) string { return t.UTC().Format(time.RFC3339Nano) } // the same in every time zone
	return map[string]any{
		"id": job.ID, "queue": job.Queue, "name": job.Name, "payload": string(job.Payload), "status": job.Status,
		"priority": job.Priority, "attempt": job.Attempt, "maxAttempts": job.MaxAttempts, "backoff": job.Backoff,
		"base": span(job.BackoffBase), "cap": span(job.BackoffCap), "jitter": jitter, "timeout": job.Timeout,
		"runAt": at(job.RunAt), "deadline": at(job.Deadline), "result": string(job.Result), "error": job.Error,
		"meta": string(job.Meta), "tenant": text(job.TenantID), "key": text(job.IdempotencyKey),
		"createdAt": at(job.CreatedAt), "startedAt": at(job.StartedAt), "completedAt": at(job.CompletedAt),
	}
}

func TestEnqueueDefaults(t *testing.T) {
	b := start(t, nil)
	ctx := as(within(t), "all")
	response, err := b.client.Enqueue(ctx, &queuev1.EnqueueRequest{Job: &queuev1.NewJob{Name: "send"}})
	if err != nil {
		t.Fatal(err)
	}
	job := b.stored(response.GetJobId())
	if job.ID == "" || job.Queue != "send" || job.Name != "send" || string(job.Payload) != "null" || job.Status != exyron.StatusPending {
		t.Errorf("a job with only a name is stored as %+v", job)
	}
	if job.MaxAttempts != 3 || job.Timeout != 30*time.Second || job.Backoff != exyron.BackoffExponential ||
		job.BackoffBase != nil || job.BackoffCap != nil || job.BackoffJitter != nil || !job.RunAt.IsZero() || !job.Deadline.IsZero() {
		t.Errorf("a job with only a name has other settings than the defaults: %+v", job)
	}

	// Zero attempts and zero timeout are values of their own, and not the defaults.
	response, err = b.client.Enqueue(ctx, &queuev1.EnqueueRequest{Job: mail(func(job *queuev1.NewJob) {
		job.Options.MaxAttempts = new(int32(0))
		job.Options.Timeout = durationpb.New(0)
		job.Options.Backoff = &queuev1.Backoff{Base: durationpb.New(0)}
	})})
	if err != nil {
		t.Fatal(err)
	}
	job = b.stored(response.GetJobId())
	if job.MaxAttempts != 0 || job.Timeout != 0 || job.BackoffBase == nil || *job.BackoffBase != 0 || job.Backoff != exyron.BackoffExponential {
		t.Errorf("a job with zero attempts, timeout and base is stored as %+v", job)
	}

	// A name that no queue may have is right for a job that has a queue.
	response, err = b.client.Enqueue(ctx, &queuev1.EnqueueRequest{Job: mail(func(job *queuev1.NewJob) { job.Name = "lock" })})
	if err != nil {
		t.Fatal(err)
	}
	if job = b.stored(response.GetJobId()); job.Name != "lock" || job.Queue != "mail" {
		t.Errorf("the job named lock is stored as %+v", job)
	}
}

func TestEnqueueAtATime(t *testing.T) {
	b := start(t, nil)
	ctx := as(within(t), "all")
	later := time.Now().Add(time.Hour).Truncate(time.Millisecond).Add(time.Microsecond)
	for name, c := range map[string]struct {
		at     time.Time
		status exyron.Status
		due    time.Time
	}{
		"a time to come":   {at: later, status: exyron.StatusScheduled, due: later.Truncate(time.Millisecond).Add(time.Millisecond)},
		"a time that was":  {at: time.Now().Add(-time.Hour), status: exyron.StatusPending},
		"a time long past": {at: time.Date(1960, 1, 1, 0, 0, 0, 0, time.UTC), status: exyron.StatusPending},
	} {
		response, err := b.client.Enqueue(ctx, &queuev1.EnqueueRequest{Job: mail(func(job *queuev1.NewJob) {
			job.Options.Start = &queuev1.EnqueueOptions_RunAt{RunAt: timestamppb.New(c.at)}
		})})
		if err != nil {
			t.Errorf("%s: %v", name, err)
			continue
		}
		job := b.stored(response.GetJobId())
		if job.Status != c.status || (!c.due.IsZero() && !job.RunAt.Equal(c.due)) {
			t.Errorf("%s: the job is %s and due at %v, want %s and %v", name, job.Status, job.RunAt, c.status, c.due)
		}
	}
}

func TestEnqueueBatch(t *testing.T) {
	b := start(t, nil)
	ctx := as(within(t), "all")
	response, err := b.client.EnqueueBatch(ctx, &queuev1.EnqueueBatchRequest{Jobs: []*queuev1.NewJob{
		mail(func(job *queuev1.NewJob) { job.Id = "first" }),
		{Name: "bill", Options: &queuev1.EnqueueOptions{Queue: "bills"}},
		mail(func(job *queuev1.NewJob) { job.Id = "third" }),
	}})
	if err != nil {
		t.Fatal(err)
	}
	ids := response.GetJobIds()
	if len(ids) != 3 || ids[0] != "first" || ids[1] == "" || ids[2] != "third" {
		t.Fatalf("the ids of the batch are %q", ids)
	}
	for i, queue := range []string{"mail", "bills", "mail"} {
		if job := b.stored(ids[i]); job.Queue != queue || job.Status != exyron.StatusPending {
			t.Errorf("job %d of the batch is stored as %+v", i, job)
		}
	}

	empty, err := b.client.EnqueueBatch(ctx, &queuev1.EnqueueBatchRequest{})
	if err != nil || len(empty.GetJobIds()) != 0 {
		t.Errorf("a batch without jobs returned %v, %v", empty, err)
	}

	// Two jobs of one request with the same id: the client of the library refuses that, for the
	// request as a whole, and nothing goes to the store.
	added := b.store.added.Load()
	_, err = b.client.EnqueueBatch(ctx, &queuev1.EnqueueBatchRequest{Jobs: []*queuev1.NewJob{
		mail(func(job *queuev1.NewJob) { job.Id = "twice" }),
		mail(func(job *queuev1.NewJob) { job.Id = "twice" }),
	}})
	detail := wantStatus(t, err, codes.InvalidArgument, queuev1.ErrorReason_ERROR_REASON_INVALID_JOB)
	if detail.GetField() != "" || len(detail.GetJobIds()) != 0 || b.store.added.Load() != added {
		t.Errorf("two jobs with one id: the detail is %v, and the store was asked to add %d jobs", detail, b.store.added.Load()-added)
	}

	// An id that is taken: the status has the ids of the request, in its order.
	_, err = b.client.EnqueueBatch(ctx, &queuev1.EnqueueBatchRequest{Jobs: []*queuev1.NewJob{
		mail(func(job *queuev1.NewJob) { job.Id = "new" }),
		mail(func(job *queuev1.NewJob) { job.Id = "first" }),
	}})
	detail = wantStatus(t, err, codes.AlreadyExists, queuev1.ErrorReason_ERROR_REASON_JOB_EXISTS)
	if !slices.Equal(detail.GetJobIds(), []string{"new", "first"}) {
		t.Errorf("the status for an id that is taken has the ids %q", detail.GetJobIds())
	}
}

func TestCall(t *testing.T) {
	b := start(t, nil)
	b.work("mail", map[string]exyron.Handler{
		"send":    echo,
		"nothing": func(context.Context, *exyron.Job) (json.RawMessage, error) { return nil, nil },
	})
	ctx := as(within(t), "writer")

	var header metadata.MD
	response, err := b.client.Call(ctx, &queuev1.CallRequest{Job: mail()}, grpc.Header(&header))
	if err != nil {
		t.Fatal(err)
	}
	if string(response.GetResultJson()) != `{"to":"Ada"}` || response.GetJobId() == "" {
		t.Errorf("Call returned %v", response)
	}
	if ids := header.Get(JobIDHeader); len(ids) != 1 || ids[0] != response.GetJobId() {
		t.Errorf("the header has the ids %q, want the id %q", ids, response.GetJobId())
	}
	if job := b.stored(response.GetJobId()); job.Status != exyron.StatusCompleted || job.Queue != "mail" {
		t.Errorf("after the call the job is stored as %+v", job)
	}

	// A handler that returns nothing: the result is unset, and not empty.
	response, err = b.client.Call(ctx, &queuev1.CallRequest{Job: mail(func(job *queuev1.NewJob) { job.Name = "nothing" })})
	if err != nil || response.ResultJson != nil {
		t.Errorf("the call of a handler without a result returned %v, %v", response, err)
	}

	// An id with letters that a plain header cannot have comes back as it is.
	response, err = b.client.Call(ctx, &queuev1.CallRequest{Job: mail(func(job *queuev1.NewJob) { job.Id = "Grüße ✉" })}, grpc.Header(&header))
	if err != nil || response.GetJobId() != "Grüße ✉" || !slices.Equal(header.Get(JobIDHeader), []string{"Grüße ✉"}) {
		t.Errorf("the call with an id of its own returned %v, %v, with the header %q", response, err, header.Get(JobIDHeader))
	}
}

func TestCallThroughAStoreThatHasToBeAsked(t *testing.T) {
	b := setup{wrap: func(store *faulty) exyron.Storage { return polled{store} }}.start(t)
	b.work("mail", map[string]exyron.Handler{"send": echo})
	response, err := b.client.Call(as(within(t), "writer"), &queuev1.CallRequest{Job: mail()})
	if err != nil || string(response.GetResultJson()) != `{"to":"Ada"}` {
		t.Errorf("Call returned %v, %v", response, err)
	}
}

func TestAwaitJob(t *testing.T) {
	b := start(t, nil)
	ctx := as(within(t), "writer")
	id := b.add(mail())

	// Many callers wait for one job.
	const waiters = 40
	results := make(chan error, waiters)
	for range waiters {
		go func() {
			response, err := b.client.AwaitJob(ctx, &queuev1.AwaitJobRequest{JobId: id})
			if err == nil && string(response.GetResultJson()) != `{"to":"Ada"}` {
				err = fmt.Errorf("the result is %q", response.GetResultJson())
			}
			results <- err
		}()
	}
	waitFor(t, "all callers wait", func() bool { return b.server.waiting.count() == waiters })
	b.work("mail", map[string]exyron.Handler{"send": echo})
	for range waiters {
		if err := <-results; err != nil {
			t.Error(err)
		}
	}
	waitFor(t, "no caller waits any more", func() bool { return b.server.waiting.count() == 0 })

	// A job that has ended is returned at once, to a reader too.
	response, err := b.client.AwaitJob(as(within(t), "reader"), &queuev1.AwaitJobRequest{JobId: id})
	if err != nil || string(response.GetResultJson()) != `{"to":"Ada"}` {
		t.Errorf("AwaitJob for a job that has ended returned %v, %v", response, err)
	}
}

func TestGetJob(t *testing.T) {
	b := start(t, nil)
	ctx := as(within(t), "reader")
	id := b.add(mail())
	read, err := b.client.GetJob(ctx, &queuev1.GetJobRequest{JobId: id})
	if err != nil {
		t.Fatal(err)
	}
	if job := read.GetJob(); job.GetStatus() != queuev1.JobStatus_JOB_STATUS_PENDING || job.GetId() != id || job.ResultJson != nil ||
		job.GetError() != nil || job.GetStartedAt() != nil || job.GetRunAt() != nil || string(job.GetMetaJson()) != "{}" {
		t.Errorf("a job that waits is read as %v", job)
	}

	b.work("mail", map[string]exyron.Handler{"send": echo})
	if _, err := b.client.AwaitJob(ctx, &queuev1.AwaitJobRequest{JobId: id}); err != nil {
		t.Fatal(err)
	}
	read, err = b.client.GetJob(ctx, &queuev1.GetJobRequest{JobId: id})
	if err != nil {
		t.Fatal(err)
	}
	if job := read.GetJob(); job.GetStatus() != queuev1.JobStatus_JOB_STATUS_COMPLETED || string(job.GetResultJson()) != `{"to":"Ada"}` ||
		job.GetCompletedAt() == nil || job.GetStartedAt() == nil {
		t.Errorf("a job that was completed is read as %v", job)
	}
}

// TestRefusedJob is the line "a job that the library refuses" of the table of statuses, for each
// field, and for each of the three methods that add jobs.
func TestRefusedJob(t *testing.T) {
	b := start(t, nil)
	ctx := as(within(t), "all")
	seconds := func(n int64) *durationpb.Duration { return &durationpb.Duration{Seconds: n} }
	for name, c := range map[string]struct {
		field  string
		change func(*queuev1.NewJob)
	}{
		"no name":                  {"name", func(job *queuev1.NewJob) { job.Name = "" }},
		"a name that no queue has": {"name", func(job *queuev1.NewJob) { job.Name, job.Options = "lock", nil }},
		"a queue that cannot be":   {"options.queue", func(job *queuev1.NewJob) { job.Options.Queue = "job" }},
		"negative attempts":        {"options.max_attempts", func(job *queuev1.NewJob) { job.Options.MaxAttempts = new(int32(-1)) }},
		"a negative delay":         {"options.delay", func(job *queuev1.NewJob) { job.Options.Start = &queuev1.EnqueueOptions_Delay{Delay: seconds(-1)} }},
		"a delay that is not one": {"options.delay", func(job *queuev1.NewJob) {
			job.Options.Start = &queuev1.EnqueueOptions_Delay{Delay: &durationpb.Duration{Seconds: 1, Nanos: -5}}
		}},
		"a delay that Go cannot hold": {"options.delay", func(job *queuev1.NewJob) {
			job.Options.Start = &queuev1.EnqueueOptions_Delay{Delay: seconds(10_000_000_000)}
		}},
		"a start after the year 9999": {"options.run_at", func(job *queuev1.NewJob) {
			job.Options.Start = &queuev1.EnqueueOptions_RunAt{RunAt: &timestamppb.Timestamp{Seconds: 300_000_000_000}}
		}},
		"a start at the zero time": {"options.run_at", func(job *queuev1.NewJob) {
			job.Options.Start = &queuev1.EnqueueOptions_RunAt{RunAt: timestamppb.New(time.Time{})}
		}},
		"a negative timeout":         {"options.timeout", func(job *queuev1.NewJob) { job.Options.Timeout = seconds(-1) }},
		"a timeout that is too long": {"options.timeout", func(job *queuev1.NewJob) { job.Options.Timeout = seconds(10_000_000_000) }},
		"a kind of backoff":          {"options.backoff.kind", func(job *queuev1.NewJob) { job.Options.Backoff = &queuev1.Backoff{Kind: 99} }},
		"a negative base":            {"options.backoff.base", func(job *queuev1.NewJob) { job.Options.Backoff = &queuev1.Backoff{Base: seconds(-1)} }},
		"a negative cap":             {"options.backoff.cap", func(job *queuev1.NewJob) { job.Options.Backoff = &queuev1.Backoff{Cap: seconds(-1)} }},
		"a deadline that is no time": {"options.deadline", func(job *queuev1.NewJob) { job.Options.Deadline = &timestamppb.Timestamp{Seconds: 300_000_000_000} }},
		"a payload that is no JSON":  {"payload_json", func(job *queuev1.NewJob) { job.PayloadJson = []byte(`{"to":`) }},
		"a meta that is no object":   {"options.meta_json", func(job *queuev1.NewJob) { job.Options.MetaJson = []byte(`[1]`) }},
	} {
		_, err := b.client.Enqueue(ctx, &queuev1.EnqueueRequest{Job: mail(c.change)})
		detail := wantStatus(t, err, codes.InvalidArgument, queuev1.ErrorReason_ERROR_REASON_INVALID_JOB)
		if detail.GetField() != "job."+c.field || len(detail.GetJobIds()) != 0 || !strings.HasPrefix(status.Convert(err).Message(), "job."+c.field+": ") {
			t.Errorf("%s, with Enqueue: the status is %v, want the field job.%s", name, err, c.field)
		}
		_, err = b.client.Call(ctx, &queuev1.CallRequest{Job: mail(c.change)})
		if detail = wantStatus(t, err, codes.InvalidArgument, queuev1.ErrorReason_ERROR_REASON_INVALID_JOB); detail.GetField() != "job."+c.field {
			t.Errorf("%s, with Call: the status is %v, want the field job.%s", name, err, c.field)
		}
		_, err = b.client.EnqueueBatch(ctx, &queuev1.EnqueueBatchRequest{Jobs: []*queuev1.NewJob{mail(), mail(c.change)}})
		if detail = wantStatus(t, err, codes.InvalidArgument, queuev1.ErrorReason_ERROR_REASON_INVALID_JOB); detail.GetField() != "jobs[1]."+c.field {
			t.Errorf("%s, with EnqueueBatch: the status is %v, want the field jobs[1].%s", name, err, c.field)
		}
	}

	// A request without a job.
	_, err := b.client.Enqueue(ctx, &queuev1.EnqueueRequest{})
	if detail := wantStatus(t, err, codes.InvalidArgument, queuev1.ErrorReason_ERROR_REASON_INVALID_JOB); detail.GetField() != "job" {
		t.Errorf("a request without a job: the status is %v, want the field job", err)
	}
	_, err = b.client.Call(ctx, &queuev1.CallRequest{})
	if detail := wantStatus(t, err, codes.InvalidArgument, queuev1.ErrorReason_ERROR_REASON_INVALID_JOB); detail.GetField() != "job" {
		t.Errorf("a call without a job: the status is %v, want the field job", err)
	}

	if added := b.store.added.Load(); added != 0 {
		t.Errorf("the store was asked to add %d jobs, although every request was refused", added)
	}
	if b.server.waiting.count() != 0 {
		t.Errorf("%d calls still count as waiting", b.server.waiting.count())
	}
}

// TestJobExists is the line "the id is taken" of the table of statuses.
func TestJobExists(t *testing.T) {
	b := start(t, nil)
	ctx := as(within(t), "writer")
	taken := mail(func(job *queuev1.NewJob) { job.Id = "taken" })
	if _, err := b.client.Enqueue(ctx, &queuev1.EnqueueRequest{Job: taken}); err != nil {
		t.Fatal(err)
	}
	_, err := b.client.Enqueue(ctx, &queuev1.EnqueueRequest{Job: taken})
	detail := wantStatus(t, err, codes.AlreadyExists, queuev1.ErrorReason_ERROR_REASON_JOB_EXISTS)
	if !slices.Equal(detail.GetJobIds(), []string{"taken"}) {
		t.Errorf("the status has the ids %q", detail.GetJobIds())
	}
	_, err = b.client.Call(ctx, &queuev1.CallRequest{Job: taken})
	wantStatus(t, err, codes.AlreadyExists, queuev1.ErrorReason_ERROR_REASON_JOB_EXISTS)
	waitFor(t, "the call that failed waits no more", func() bool { return b.server.waiting.count() == 0 })
}

// TestJobNotFound is the line "there is no such job" of the table of statuses.
func TestJobNotFound(t *testing.T) {
	b := start(t, nil)
	ctx := as(within(t), "all")
	_, err := b.client.GetJob(ctx, &queuev1.GetJobRequest{JobId: "nowhere"})
	detail := wantStatus(t, err, codes.NotFound, queuev1.ErrorReason_ERROR_REASON_JOB_NOT_FOUND)
	if !slices.Equal(detail.GetJobIds(), []string{"nowhere"}) {
		t.Errorf("the status has the ids %q", detail.GetJobIds())
	}
	_, err = b.client.AwaitJob(ctx, &queuev1.AwaitJobRequest{JobId: "nowhere"})
	wantStatus(t, err, codes.NotFound, queuev1.ErrorReason_ERROR_REASON_JOB_NOT_FOUND)

	// No job has an empty id, so the store is not asked.
	b.store.fail(nil, errors.New("the store was asked"))
	_, err = b.client.GetJob(ctx, &queuev1.GetJobRequest{})
	wantStatus(t, err, codes.NotFound, queuev1.ErrorReason_ERROR_REASON_JOB_NOT_FOUND)
	_, err = b.client.AwaitJob(ctx, &queuev1.AwaitJobRequest{})
	wantStatus(t, err, codes.NotFound, queuev1.ErrorReason_ERROR_REASON_JOB_NOT_FOUND)
}

// TestJobGoesAwayWhileACallWaits is the same line for a job that the store loses while a call
// waits for it. The store is one that has to be asked, so that the wait meets the loss.
func TestJobGoesAwayWhileACallWaits(t *testing.T) {
	b := setup{wrap: func(store *faulty) exyron.Storage { return polled{store} }}.start(t)
	id := b.add(mail())
	ctx := as(within(t), "reader")
	result := make(chan error, 1)
	go func() {
		_, err := b.client.AwaitJob(ctx, &queuev1.AwaitJobRequest{JobId: id})
		result <- err
	}()
	waitFor(t, "the call waits", func() bool { return b.server.waiting.count() == 1 })
	b.store.fail(nil, fmt.Errorf("%w: %q", exyron.ErrJobNotFound, id))
	detail := wantStatus(t, <-result, codes.NotFound, queuev1.ErrorReason_ERROR_REASON_JOB_NOT_FOUND)
	if !slices.Equal(detail.GetJobIds(), []string{id}) || b.seen.count() != 0 {
		t.Errorf("the status has the ids %q, and %d errors were reported", detail.GetJobIds(), b.seen.count())
	}
}

// TestStoreClosesWhileACallWaits is the line "the store cannot be reached" of the table of
// statuses for a call that waits.
func TestStoreClosesWhileACallWaits(t *testing.T) {
	b := start(t, nil)
	id := b.add(mail())
	ctx := as(within(t), "reader")
	result := make(chan error, 1)
	go func() {
		_, err := b.client.AwaitJob(ctx, &queuev1.AwaitJobRequest{JobId: id})
		result <- err
	}()
	waitFor(t, "the call waits", func() bool { return b.server.waiting.count() == 1 })
	if err := b.store.Close(); err != nil {
		t.Fatal(err)
	}
	detail := wantStatus(t, <-result, codes.Unavailable, queuev1.ErrorReason_ERROR_REASON_STORE_UNAVAILABLE)
	if !slices.Equal(detail.GetJobIds(), []string{id}) || !b.seen.has(exyron.ErrStoreClosed) {
		t.Errorf("the status has the ids %q, and %d errors were reported", detail.GetJobIds(), b.seen.count())
	}
}

// TestJobFailed is the line "the job ended without success" of the table of statuses.
func TestJobFailed(t *testing.T) {
	b := start(t, nil)
	b.work("mail", map[string]exyron.Handler{
		"send": func(context.Context, *exyron.Job) (json.RawMessage, error) {
			return nil, exyron.Permanent(errors.New("no stamps left"))
		},
	})
	ctx := as(within(t), "writer")
	var header metadata.MD
	_, err := b.client.Call(ctx, &queuev1.CallRequest{Job: mail()}, grpc.Header(&header))
	detail := wantStatus(t, err, codes.FailedPrecondition, queuev1.ErrorReason_ERROR_REASON_JOB_FAILED)
	ids := header.Get(JobIDHeader)
	if len(ids) != 1 || !slices.Equal(detail.GetJobIds(), ids) {
		t.Fatalf("the header has the ids %q, and the status %q", ids, detail.GetJobIds())
	}
	if detail.GetJobStatus() != queuev1.JobStatus_JOB_STATUS_DEAD || detail.GetJobError().GetMessage() != "no stamps left" ||
		detail.GetJobError().Code != nil || detail.GetJobError().GetRetryable() {
		t.Errorf("the status of the call says %v", detail)
	}
	_, err = b.client.AwaitJob(ctx, &queuev1.AwaitJobRequest{JobId: ids[0]})
	detail = wantStatus(t, err, codes.FailedPrecondition, queuev1.ErrorReason_ERROR_REASON_JOB_FAILED)
	if detail.GetJobStatus() != queuev1.JobStatus_JOB_STATUS_DEAD || detail.GetJobError().GetMessage() != "no stamps left" {
		t.Errorf("the status of AwaitJob says %v", detail)
	}
	// Reading the job is no failure.
	read, err := b.client.GetJob(ctx, &queuev1.GetJobRequest{JobId: ids[0]})
	if err != nil || read.GetJob().GetStatus() != queuev1.JobStatus_JOB_STATUS_DEAD || read.GetJob().GetError().GetMessage() != "no stamps left" {
		t.Errorf("GetJob returned %v, %v", read, err)
	}
}

// TestJobFailedWithACode is the same line for an error that has a code and a category, as a
// program other than a worker of this library stores it, and for one that is too long for a
// status.
func TestJobFailedWithACode(t *testing.T) {
	b := start(t, nil)
	message := strings.Repeat("é", 5000)
	b.store.hold(&exyron.Job{
		ID: "failed", Queue: "mail", Name: "send", Status: exyron.StatusFailed,
		Error: &exyron.JobError{
			Message:   message,
			Code:      new("E_NO_STAMPS"),
			Category:  new(strings.Repeat("c", 1000)),
			Stack:     new("at send (mail.js:1)"),
			Retryable: true,
		},
	})
	ctx := as(within(t), "reader")
	_, err := b.client.AwaitJob(ctx, &queuev1.AwaitJobRequest{JobId: "failed"})
	detail := wantStatus(t, err, codes.FailedPrecondition, queuev1.ErrorReason_ERROR_REASON_JOB_FAILED)
	reason := detail.GetJobError()
	if detail.GetJobStatus() != queuev1.JobStatus_JOB_STATUS_FAILED || reason.GetCode() != "E_NO_STAMPS" || !reason.GetRetryable() {
		t.Errorf("the status says %v", detail)
	}
	if got := reason.GetMessage(); len(got) != 1024 || !utf8.ValidString(got) || !strings.HasPrefix(message, got) {
		t.Errorf("the message in the status has %d bytes, want the first 1024 of it", len(got))
	}
	if got := reason.GetCategory(); got != strings.Repeat("c", 256) {
		t.Errorf("the category in the status has %d bytes, want the first 256 of it", len(got))
	}
	if size := proto.Size(status.Convert(err).Proto()); size > 4096 {
		t.Errorf("the status has %d bytes, which is too much for the trailers of some libraries", size)
	}
	read, err := b.client.GetJob(ctx, &queuev1.GetJobRequest{JobId: "failed"})
	if err != nil || read.GetJob().GetError().GetMessage() != message || len(read.GetJob().GetError().GetCategory()) != 1000 {
		t.Errorf("GetJob does not return the whole error: %v", err)
	}
}

// TestWaitEndsWithTheCaller is the line "the wait is cut off" of the table of statuses, as a
// caller meets it: its own library ends the call, and the id of the job is in the header.
func TestWaitEndsWithTheCaller(t *testing.T) {
	b := start(t, nil)
	brief, cancel := context.WithTimeout(as(within(t), "writer"), 300*time.Millisecond)
	defer cancel()
	var header metadata.MD
	_, err := b.client.Call(brief, &queuev1.CallRequest{Job: mail()}, grpc.Header(&header))
	if status.Code(err) != codes.DeadlineExceeded {
		t.Fatalf("the call without a worker returned %v, want DEADLINE_EXCEEDED", err)
	}
	ids := header.Get(JobIDHeader)
	if len(ids) != 1 {
		t.Fatalf("the call that was cut off has the header %q, want the id of its job", ids)
	}
	if job := b.stored(ids[0]); job.Status != exyron.StatusPending || job.Attempt != 1 {
		t.Errorf("after the call was cut off, the job is stored as %+v", job)
	}
	waitFor(t, "the call that was cut off waits no more", func() bool { return b.server.waiting.count() == 0 })

	// The job goes on, and AwaitJob waits for it again.
	b.work("mail", map[string]exyron.Handler{"send": echo})
	response, err := b.client.AwaitJob(as(within(t), "writer"), &queuev1.AwaitJobRequest{JobId: ids[0]})
	if err != nil || string(response.GetResultJson()) != `{"to":"Ada"}` {
		t.Errorf("AwaitJob for the job of the call that was cut off returned %v, %v", response, err)
	}
}

// TestWaitEndsInTheService is the same line as the service answers it, which a caller sees if
// its library is slower than the server. The methods are called without a server.
func TestWaitEndsInTheService(t *testing.T) {
	leaks(t)
	store := memstore.New()
	defer func() { _ = store.Close() }()
	client, err := exyron.NewClient(store, exyron.ClientConfig{})
	if err != nil {
		t.Fatal(err)
	}
	waiting := newCalls(0)
	s := &service{client: client, waiting: waiting, maxBatch: 10}
	signed := withIdentity(t.Context(), Identity{AllQueues: true, CanEnqueue: true})

	brief, cancel := context.WithTimeout(signed, 50*time.Millisecond)
	defer cancel()
	_, err = s.Call(brief, &queuev1.CallRequest{Job: mail(func(job *queuev1.NewJob) { job.Id = "called" })})
	detail := wantStatus(t, err, codes.DeadlineExceeded, queuev1.ErrorReason_ERROR_REASON_WAIT_ENDED)
	if !slices.Equal(detail.GetJobIds(), []string{"called"}) {
		t.Errorf("the status of the call has the ids %q", detail.GetJobIds())
	}

	brief, cancel = context.WithTimeout(signed, 50*time.Millisecond)
	defer cancel()
	_, err = s.AwaitJob(brief, &queuev1.AwaitJobRequest{JobId: "called"})
	detail = wantStatus(t, err, codes.DeadlineExceeded, queuev1.ErrorReason_ERROR_REASON_WAIT_ENDED)
	if !slices.Equal(detail.GetJobIds(), []string{"called"}) {
		t.Errorf("the status of AwaitJob has the ids %q", detail.GetJobIds())
	}

	gone, leave := context.WithCancel(signed)
	result := make(chan error, 1)
	go func() {
		_, err := s.AwaitJob(gone, &queuev1.AwaitJobRequest{JobId: "called"})
		result <- err
	}()
	waitFor(t, "the call waits", func() bool { return waiting.count() == 1 })
	leave()
	wantStatus(t, <-result, codes.Canceled, queuev1.ErrorReason_ERROR_REASON_WAIT_ENDED)
	if waiting.count() != 0 {
		t.Errorf("%d calls still count as waiting", waiting.count())
	}

	// A caller that is gone before the store is asked.
	_, err = s.Enqueue(gone, &queuev1.EnqueueRequest{Job: mail(func(job *queuev1.NewJob) { job.Id = "late" })})
	detail = wantStatus(t, err, codes.Canceled, queuev1.ErrorReason_ERROR_REASON_WAIT_ENDED)
	if !slices.Equal(detail.GetJobIds(), []string{"late"}) {
		t.Errorf("the status of Enqueue has the ids %q", detail.GetJobIds())
	}
}

// TestStoreUnavailable is the line "the store cannot be reached" of the table of statuses.
func TestStoreUnavailable(t *testing.T) {
	b := start(t, nil)
	ctx := as(within(t), "all")
	id := b.add(mail())
	down := errors.New("dial tcp 10.1.2.3:6379: connection refused")
	b.store.fail(down, down)

	check := func(method string, err error, ids int) {
		t.Helper()
		detail := wantStatus(t, err, codes.Unavailable, queuev1.ErrorReason_ERROR_REASON_STORE_UNAVAILABLE)
		if len(detail.GetJobIds()) != ids {
			t.Errorf("%s: the status has the ids %q, want %d", method, detail.GetJobIds(), ids)
		}
		if text := err.Error(); strings.Contains(text, "10.1.2.3") || strings.Contains(text, "refused") {
			t.Errorf("%s: the status tells the caller about the store: %s", method, text)
		}
	}
	_, err := b.client.Enqueue(ctx, &queuev1.EnqueueRequest{Job: mail()})
	check("Enqueue", err, 1)
	_, err = b.client.EnqueueBatch(ctx, &queuev1.EnqueueBatchRequest{Jobs: []*queuev1.NewJob{mail(), mail(), mail()}})
	check("EnqueueBatch", err, 3)
	_, err = b.client.Call(ctx, &queuev1.CallRequest{Job: mail()})
	check("Call", err, 1)
	_, err = b.client.GetJob(ctx, &queuev1.GetJobRequest{JobId: id})
	check("GetJob", err, 1)
	_, err = b.client.AwaitJob(ctx, &queuev1.AwaitJobRequest{JobId: id})
	check("AwaitJob", err, 1)
	if !b.seen.has(down) || b.seen.count() != 5 {
		t.Errorf("%d errors were reported, want the one of the store 5 times", b.seen.count())
	}

	// A store that is closed.
	b.store.fail(nil, nil)
	if err := b.store.Close(); err != nil {
		t.Fatal(err)
	}
	_, err = b.client.Enqueue(ctx, &queuev1.EnqueueRequest{Job: mail()})
	check("Enqueue on a closed store", err, 1)
	_, err = b.client.GetJob(ctx, &queuev1.GetJobRequest{JobId: id})
	check("GetJob on a closed store", err, 1)
	if !b.seen.has(exyron.ErrStoreClosed) {
		t.Error("the error of the closed store was not reported")
	}
}

// TestFormatMismatch is the line "another version of the format" of the table of statuses.
func TestFormatMismatch(t *testing.T) {
	b := start(t, nil)
	ctx := as(within(t), "all")
	id := b.add(mail())
	other := fmt.Errorf("the store has version 2: %w", exyron.ErrFormatMismatch)
	b.store.fail(other, other)

	_, err := b.client.Enqueue(ctx, &queuev1.EnqueueRequest{Job: mail()})
	wantStatus(t, err, codes.FailedPrecondition, queuev1.ErrorReason_ERROR_REASON_FORMAT_MISMATCH)
	_, err = b.client.Call(ctx, &queuev1.CallRequest{Job: mail()})
	wantStatus(t, err, codes.FailedPrecondition, queuev1.ErrorReason_ERROR_REASON_FORMAT_MISMATCH)
	_, err = b.client.GetJob(ctx, &queuev1.GetJobRequest{JobId: id})
	wantStatus(t, err, codes.FailedPrecondition, queuev1.ErrorReason_ERROR_REASON_FORMAT_MISMATCH)
	_, err = b.client.AwaitJob(ctx, &queuev1.AwaitJobRequest{JobId: id})
	wantStatus(t, err, codes.FailedPrecondition, queuev1.ErrorReason_ERROR_REASON_FORMAT_MISMATCH)
	if !b.seen.has(exyron.ErrFormatMismatch) || b.seen.count() != 4 {
		t.Errorf("%d errors were reported, want the one of the store 4 times", b.seen.count())
	}
}

// TestLargeBatchInAStatus checks that a status stays small when the request was large.
func TestLargeBatchInAStatus(t *testing.T) {
	b := start(t, nil)
	b.store.fail(errors.New("down"), nil)
	jobs := make([]*queuev1.NewJob, 500)
	for i := range jobs {
		jobs[i] = mail()
	}
	_, err := b.client.EnqueueBatch(as(within(t), "all"), &queuev1.EnqueueBatchRequest{Jobs: jobs})
	detail := wantStatus(t, err, codes.Unavailable, queuev1.ErrorReason_ERROR_REASON_STORE_UNAVAILABLE)
	if len(detail.GetJobIds()) != 0 {
		t.Errorf("the status has %d ids, want none, since 500 are too long for it", len(detail.GetJobIds()))
	}
}
