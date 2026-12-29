package rpc

import (
	"encoding/json"
	"math"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/DragonUncaged/exyron-go"
	"github.com/DragonUncaged/exyron-go/rpc/queuev1"
)

func TestJobOf(t *testing.T) {
	at := func(second int) time.Time { return time.Date(2030, 1, 2, 3, 4, second, 5_000_000, time.UTC) }
	got := jobOf(&exyron.Job{
		ID:             "id",
		Queue:          "mail",
		Name:           "send",
		Payload:        json.RawMessage(`[1]`),
		Status:         exyron.StatusDead,
		Priority:       2.5, // only a job of an early version of the Node package has one that is no whole number
		Attempt:        4,
		MaxAttempts:    4,
		Backoff:        exyron.BackoffFixed,
		BackoffBase:    new(1500 * time.Millisecond),
		BackoffCap:     new(time.Hour),
		BackoffJitter:  new(true),
		Timeout:        time.Minute,
		RunAt:          at(1),
		Deadline:       at(2),
		Cron:           new("* * * * *"),
		Result:         json.RawMessage(`null`),
		Error:          &exyron.JobError{Message: "no", Code: new("E"), Stack: new("at x"), Category: new("mail"), Retryable: true},
		Meta:           json.RawMessage(`{"a":1}`),
		SchemaVersion:  new(2.0),
		TenantID:       new("acme"),
		IdempotencyKey: new("key"),
		WorkflowID:     new("flow"),
		StepID:         new("step"),
		ParentJobID:    new("parent"),
		TraceID:        new("trace"),
		SpanID:         new("span"),
		CreatedAt:      at(3),
		StartedAt:      at(4),
		CompletedAt:    at(5),
	})
	want := &queuev1.Job{
		Id:          "id",
		Queue:       "mail",
		Name:        "send",
		PayloadJson: []byte(`[1]`),
		Status:      queuev1.JobStatus_JOB_STATUS_DEAD,
		Priority:    2.5,
		Attempt:     4,
		MaxAttempts: 4,
		Backoff: &queuev1.Backoff{
			Kind:   queuev1.BackoffKind_BACKOFF_KIND_FIXED,
			Base:   durationpb.New(1500 * time.Millisecond),
			Cap:    durationpb.New(time.Hour),
			Jitter: new(true),
		},
		Timeout:        durationpb.New(time.Minute),
		RunAt:          timestamppb.New(at(1)),
		Deadline:       timestamppb.New(at(2)),
		ResultJson:     []byte(`null`),
		Error:          &queuev1.JobError{Message: "no", Code: new("E"), Category: new("mail"), Retryable: true},
		MetaJson:       []byte(`{"a":1}`),
		TenantId:       new("acme"),
		IdempotencyKey: new("key"),
		CreatedAt:      timestamppb.New(at(3)),
		StartedAt:      timestamppb.New(at(4)),
		CompletedAt:    timestamppb.New(at(5)),
		Cron:           new("* * * * *"),
		SchemaVersion:  new(2.0),
		WorkflowId:     new("flow"),
		StepId:         new("step"),
		ParentJobId:    new("parent"),
		TraceId:        new("trace"),
		SpanId:         new("span"),
	}
	if !proto.Equal(got, want) {
		t.Errorf("jobOf returned\n%v\nwant\n%v", got, want)
	}

	// A job with nothing but what every job has: what is not there is unset, and not empty.
	bare := jobOf(&exyron.Job{ID: "id", Queue: "q", Name: "n", Status: exyron.StatusPending, Backoff: exyron.BackoffExponential})
	wantBare := &queuev1.Job{
		Id: "id", Queue: "q", Name: "n",
		Status:  queuev1.JobStatus_JOB_STATUS_PENDING,
		Backoff: &queuev1.Backoff{Kind: queuev1.BackoffKind_BACKOFF_KIND_EXPONENTIAL},
		Timeout: durationpb.New(0),
	}
	if !proto.Equal(bare, wantBare) || bare.ResultJson != nil || bare.TenantId != nil {
		t.Errorf("jobOf returned\n%v\nfor a job without anything, want\n%v", bare, wantBare)
	}
}

func TestStatusAndBackoffOf(t *testing.T) {
	for status, want := range map[exyron.Status]queuev1.JobStatus{
		exyron.StatusPending:   queuev1.JobStatus_JOB_STATUS_PENDING,
		exyron.StatusScheduled: queuev1.JobStatus_JOB_STATUS_SCHEDULED,
		exyron.StatusActive:    queuev1.JobStatus_JOB_STATUS_ACTIVE,
		exyron.StatusCompleted: queuev1.JobStatus_JOB_STATUS_COMPLETED,
		exyron.StatusFailed:    queuev1.JobStatus_JOB_STATUS_FAILED,
		exyron.StatusDead:      queuev1.JobStatus_JOB_STATUS_DEAD,
		"paused":               queuev1.JobStatus_JOB_STATUS_UNSPECIFIED,
		"":                     queuev1.JobStatus_JOB_STATUS_UNSPECIFIED,
	} {
		if got := statusOf(status); got != want {
			t.Errorf("the status %q is sent as %v, want %v", status, got, want)
		}
	}
	for backoff, want := range map[exyron.Backoff]queuev1.BackoffKind{
		exyron.BackoffFixed:       queuev1.BackoffKind_BACKOFF_KIND_FIXED,
		exyron.BackoffLinear:      queuev1.BackoffKind_BACKOFF_KIND_LINEAR,
		exyron.BackoffExponential: queuev1.BackoffKind_BACKOFF_KIND_EXPONENTIAL,
		"custom":                  queuev1.BackoffKind_BACKOFF_KIND_EXPONENTIAL,
	} {
		if got := backoffOf(&exyron.Job{Backoff: backoff}).GetKind(); got != want {
			t.Errorf("the backoff %q is sent as %v, want %v", backoff, got, want)
		}
	}
}

func TestDurationAndMoment(t *testing.T) {
	for name, c := range map[string]struct {
		in   *durationpb.Duration
		want time.Duration
		ok   bool
	}{
		"zero":                 {&durationpb.Duration{}, 0, true},
		"a second and a half":  {&durationpb.Duration{Seconds: 1, Nanos: 500_000_000}, 1500 * time.Millisecond, true},
		"negative":             {&durationpb.Duration{Seconds: -2}, -2 * time.Second, true},
		"the longest":          {&durationpb.Duration{Seconds: math.MaxInt64/int64(time.Second) - 1, Nanos: 999_999_999}, math.MaxInt64 - 854_775_808, true},
		"one second too long":  {&durationpb.Duration{Seconds: math.MaxInt64 / int64(time.Second)}, 0, false},
		"too long, negative":   {&durationpb.Duration{Seconds: -math.MaxInt64 / int64(time.Second)}, 0, false},
		"ten thousand years":   {&durationpb.Duration{Seconds: 315_576_000_000}, 0, false},
		"more than gRPC takes": {&durationpb.Duration{Seconds: 315_576_000_001}, 0, false},
		"signs that differ":    {&durationpb.Duration{Seconds: 1, Nanos: -1}, 0, false},
		"too many nanoseconds": {&durationpb.Duration{Nanos: 1_000_000_000}, 0, false},
		"none":                 {nil, 0, false},
	} {
		if got, err := duration(c.in); got != c.want || (err == nil) != c.ok {
			t.Errorf("%s: duration returned %v, %v", name, got, err)
		}
	}
	for name, c := range map[string]struct {
		in   *timestamppb.Timestamp
		want time.Time
		ok   bool
	}{
		"1970":                 {&timestamppb.Timestamp{}, time.Unix(0, 0).UTC(), true},
		"before 1970":          {&timestamppb.Timestamp{Seconds: -86400}, time.Date(1969, 12, 31, 0, 0, 0, 0, time.UTC), true},
		"with nanoseconds":     {&timestamppb.Timestamp{Seconds: 1, Nanos: 7}, time.Unix(1, 7).UTC(), true},
		"the year 10000":       {&timestamppb.Timestamp{Seconds: 253_402_300_800}, time.Time{}, false},
		"before the year 1":    {&timestamppb.Timestamp{Seconds: -62_135_596_801}, time.Time{}, false},
		"negative nanoseconds": {&timestamppb.Timestamp{Nanos: -1}, time.Time{}, false},
		"none":                 {nil, time.Time{}, false},
	} {
		if got, err := moment(c.in); !got.Equal(c.want) || (err == nil) != c.ok {
			t.Errorf("%s: moment returned %v, %v", name, got, err)
		}
	}
}

func TestShort(t *testing.T) {
	for _, c := range []struct {
		text  string
		limit int
		want  string
	}{
		{"", 4, ""},
		{"mail", 4, "mail"},
		{"mails", 4, "mail"},
		{"Grüße", 3, "Gr"}, // not half of the ü
		{"Grüße", 4, "Grü"},
		{"✉✉", 5, "✉"},
		{"✉", 2, ""},
	} {
		if got := short(c.text, c.limit); got != c.want || !utf8.ValidString(got) {
			t.Errorf("short(%q, %d) is %q, want %q", c.text, c.limit, got, c.want)
		}
	}
	if got := shortLabel(nil, 4); got != nil {
		t.Errorf("shortLabel of nothing is %q", *got)
	}
	whole := new("mail")
	if got := shortLabel(whole, 4); got != whole {
		t.Error("shortLabel made another text of one that fits")
	}
	if got := shortLabel(new("mails"), 4); got == nil || *got != "mail" {
		t.Errorf("shortLabel of a text that is too long is %v", got)
	}

	if got := forStatus([]string{strings.Repeat("a", 1024), strings.Repeat("b", 1024)}); len(got) != 2 {
		t.Errorf("ids of %d bytes are left out of a status", maxStatusIDs)
	}
	if got := forStatus([]string{strings.Repeat("a", 1024), strings.Repeat("b", 1025)}); got != nil {
		t.Errorf("ids of more than %d bytes are in a status", maxStatusIDs)
	}
	if got := forStatus(nil); len(got) != 0 {
		t.Errorf("no ids became %q", got)
	}
}

func TestRefusalUnder(t *testing.T) {
	if got := (&refusal{}).under("jobs[2]"); got != "jobs[2]" {
		t.Errorf("a refusal of a whole job is named %q", got)
	}
	if got := (&refusal{field: "options.queue"}).under("job"); got != "job.options.queue" {
		t.Errorf("a refusal of a field is named %q", got)
	}
}
