package exyron_test

import (
	"encoding/json"
	"errors"
	"math"
	"testing"
	"time"

	exyron "github.com/DragonUncaged/exyron-go"
)

func TestNewJob(t *testing.T) {
	before := time.Now().Truncate(time.Millisecond)
	job := exyron.NewJob("mail.send", json.RawMessage(`{"to":"a"}`))

	if job.Queue != "mail.send" || job.Name != "mail.send" || string(job.Payload) != `{"to":"a"}` {
		t.Errorf("the job is %+v", job)
	}
	if job.Status != exyron.StatusPending || job.Attempt != 1 || job.MaxAttempts != 3 ||
		job.Backoff != exyron.BackoffExponential || job.Timeout != 30*time.Second {
		t.Errorf("the defaults are not those of the Node version: %+v", job)
	}
	if job.CreatedAt.Before(before) || job.CreatedAt.After(time.Now()) || job.CreatedAt.Nanosecond()%1e6 != 0 {
		t.Errorf("CreatedAt is %v, want now in whole milliseconds", job.CreatedAt)
	}
	if other := exyron.NewJob("mail.send", nil); len(job.ID) != 26 || other.ID == job.ID {
		t.Errorf("the ids are %q and %q", job.ID, other.ID)
	}
	if err := job.Validate(); err != nil {
		t.Error(err)
	}
}

func TestValidate(t *testing.T) {
	ok := map[string]func(*exyron.Job){
		"a payload of null":        func(j *exyron.Job) { j.Payload = json.RawMessage("null") },
		"a scheduled job":          func(j *exyron.Job) { j.Status = exyron.StatusScheduled },
		"run zero, as in Node":     func(j *exyron.Job) { j.Attempt = 0 },
		"the highest priority":     func(j *exyron.Job) { j.Priority = 2147483647 },
		"the lowest priority":      func(j *exyron.Job) { j.Priority = -2147483648 },
		"no runs":                  func(j *exyron.Job) { j.MaxAttempts = 0 },
		"no meta":                  func(j *exyron.Job) { j.Meta = nil },
		"a meta with spaces":       func(j *exyron.Job) { j.Meta = json.RawMessage(" {} ") },
		"an id of any form":        func(j *exyron.Job) { j.ID = "job:1 \x00" },
		"a queue that is close":    func(j *exyron.Job) { j.Queue = "jobs" },
		"a queue in capitals":      func(j *exyron.Job) { j.Queue = "Lock" },
		"the last time":            func(j *exyron.Job) { j.Deadline = time.UnixMilli(8_640_000_000_000_000) },
		"a job that is named lock": func(j *exyron.Job) { j.Name = "lock" },
		"a backoff of its own":     func(j *exyron.Job) { j.Backoff = "custom" },
		"texts in UTF-8": func(j *exyron.Job) {
			text := "日本\x00\ufffd"
			j.ID, j.Queue, j.Name, j.Cron, j.TenantID = text, text, text, &text, &text
			j.Error = &exyron.JobError{Message: text, Code: &text, Category: &text, Stack: &text}
		},
	}
	for name, change := range ok {
		t.Run(name, func(t *testing.T) {
			job := exyron.NewJob("mail", json.RawMessage("1"))
			change(job)
			if err := job.Validate(); err != nil {
				t.Error(err)
			}
		})
	}

	refused := map[string]struct {
		change func(*exyron.Job)
		want   error
	}{
		"a queue named job":        {func(j *exyron.Job) { j.Queue = "job" }, exyron.ErrInvalidQueue},
		"a queue named lock":       {func(j *exyron.Job) { j.Queue = "lock" }, exyron.ErrInvalidQueue},
		"an empty id":              {func(j *exyron.Job) { j.ID = "" }, exyron.ErrInvalidJob},
		"a job built by hand":      {func(j *exyron.Job) { *j = exyron.Job{ID: "1", Queue: "a", Name: "a", Payload: j.Payload} }, exyron.ErrInvalidJob},
		"an empty queue":           {func(j *exyron.Job) { j.Queue = "" }, exyron.ErrInvalidJob},
		"an empty name":            {func(j *exyron.Job) { j.Name = "" }, exyron.ErrInvalidJob},
		"no status":                {func(j *exyron.Job) { j.Status = "" }, exyron.ErrInvalidJob},
		"an active job":            {func(j *exyron.Job) { j.Status = exyron.StatusActive }, exyron.ErrInvalidJob},
		"a status of its own":      {func(j *exyron.Job) { j.Status = "new" }, exyron.ErrInvalidJob},
		"no CreatedAt":             {func(j *exyron.Job) { j.CreatedAt = time.Time{} }, exyron.ErrInvalidJob},
		"a priority of NaN":        {func(j *exyron.Job) { j.Priority = math.NaN() }, exyron.ErrInvalidJob},
		"a priority of 1.5":        {func(j *exyron.Job) { j.Priority = 1.5 }, exyron.ErrInvalidJob},
		"a priority too high":      {func(j *exyron.Job) { j.Priority = 2147483648 }, exyron.ErrInvalidJob},
		"a priority too low":       {func(j *exyron.Job) { j.Priority = -2147483649 }, exyron.ErrInvalidJob},
		"an infinite priority":     {func(j *exyron.Job) { j.Priority = math.Inf(-1) }, exyron.ErrInvalidJob},
		"a schema version of NaN":  {func(j *exyron.Job) { j.SchemaVersion = new(math.NaN()) }, exyron.ErrInvalidJob},
		"an infinite version":      {func(j *exyron.Job) { j.SchemaVersion = new(math.Inf(1)) }, exyron.ErrInvalidJob},
		"no payload":               {func(j *exyron.Job) { j.Payload = nil }, exyron.ErrInvalidJob},
		"an empty payload":         {func(j *exyron.Job) { j.Payload = json.RawMessage{} }, exyron.ErrInvalidJob},
		"a negative run limit":     {func(j *exyron.Job) { j.MaxAttempts = -1 }, exyron.ErrInvalidJob},
		"a payload that is broken": {func(j *exyron.Job) { j.Payload = json.RawMessage("{") }, exyron.ErrInvalidJob},
		"a payload not in UTF-8":   {func(j *exyron.Job) { j.Payload = json.RawMessage("\"\xff\"") }, exyron.ErrInvalidJob},
		"a result that is broken":  {func(j *exyron.Job) { j.Result = json.RawMessage("{") }, exyron.ErrInvalidJob},
		"a meta that is broken":    {func(j *exyron.Job) { j.Meta = json.RawMessage("{") }, exyron.ErrInvalidJob},
		"a meta of spaces":         {func(j *exyron.Job) { j.Meta = json.RawMessage(" ") }, exyron.ErrInvalidJob},
		"a meta that is a list":    {func(j *exyron.Job) { j.Meta = json.RawMessage("[]") }, exyron.ErrInvalidJob},
		"an id not in UTF-8":       {func(j *exyron.Job) { j.ID = "\xff" }, exyron.ErrInvalidJob},
		"a queue not in UTF-8":     {func(j *exyron.Job) { j.Queue = "\xff" }, exyron.ErrInvalidJob},
		"a name not in UTF-8":      {func(j *exyron.Job) { j.Name = "\xff" }, exyron.ErrInvalidJob},
		"a status not in UTF-8":    {func(j *exyron.Job) { j.Status = "pending\xff" }, exyron.ErrInvalidJob},
		"a backoff not in UTF-8":   {func(j *exyron.Job) { j.Backoff = "\xff" }, exyron.ErrInvalidJob},
		"a cron not in UTF-8":      {func(j *exyron.Job) { j.Cron = new("\xff") }, exyron.ErrInvalidJob},
		"a tenant not in UTF-8":    {func(j *exyron.Job) { j.TenantID = new("a\xff") }, exyron.ErrInvalidJob},
		"a key not in UTF-8":       {func(j *exyron.Job) { j.IdempotencyKey = new("\xe2\x82") }, exyron.ErrInvalidJob},
		"a workflow not in UTF-8":  {func(j *exyron.Job) { j.WorkflowID = new("\xff") }, exyron.ErrInvalidJob},
		"a step not in UTF-8":      {func(j *exyron.Job) { j.StepID = new("\xff") }, exyron.ErrInvalidJob},
		"a parent not in UTF-8":    {func(j *exyron.Job) { j.ParentJobID = new("\xff") }, exyron.ErrInvalidJob},
		"a trace not in UTF-8":     {func(j *exyron.Job) { j.TraceID = new("\xff") }, exyron.ErrInvalidJob},
		"a span not in UTF-8":      {func(j *exyron.Job) { j.SpanID = new("\xed\xa0\x80") }, exyron.ErrInvalidJob},
		"an error not in UTF-8":    {func(j *exyron.Job) { j.Error = &exyron.JobError{Message: "\xff"} }, exyron.ErrInvalidJob},
		"a code not in UTF-8":      {func(j *exyron.Job) { j.Error = &exyron.JobError{Code: new("\xff")} }, exyron.ErrInvalidJob},
		"a category not in UTF-8":  {func(j *exyron.Job) { j.Error = &exyron.JobError{Category: new("\xff")} }, exyron.ErrInvalidJob},
		"a stack not in UTF-8":     {func(j *exyron.Job) { j.Error = &exyron.JobError{Stack: new("\xff")} }, exyron.ErrInvalidJob},
		"a time after the last":    {func(j *exyron.Job) { j.RunAt = time.UnixMilli(8_640_000_000_000_001) }, exyron.ErrInvalidJob},
		"a time before the first":  {func(j *exyron.Job) { j.CreatedAt = time.UnixMilli(-8_640_000_000_000_001) }, exyron.ErrInvalidJob},
	}
	for name, c := range refused {
		t.Run(name, func(t *testing.T) {
			job := exyron.NewJob("mail", json.RawMessage("1"))
			c.change(job)
			if err := job.Validate(); !errors.Is(err, c.want) {
				t.Errorf("Validate returned %v, want %v", err, c.want)
			}
		})
	}
}

func TestCheckQueue(t *testing.T) {
	for _, name := range []string{"job", "lock"} {
		if err := exyron.CheckQueue(name); !errors.Is(err, exyron.ErrInvalidQueue) || errors.Is(err, exyron.ErrInvalidJob) {
			t.Errorf("CheckQueue(%q) returned %v", name, err)
		}
	}
	if err := exyron.CheckQueue("mail"); err != nil {
		t.Error(err)
	}
}
