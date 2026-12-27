package exyron_test

import (
	"errors"
	"math"
	"reflect"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	exyron "github.com/DragonUncaged/exyron-go"
	"github.com/DragonUncaged/exyron-go/memstore"
)

func newJob(t *testing.T, task exyron.Task[string, exyron.None], options ...exyron.Option) *exyron.Job {
	t.Helper()
	job, err := task.NewJob("in", options...)
	if err != nil {
		t.Fatal(err)
	}
	return job
}

// Each option changes its field and nothing else, for a task and for one job.
func TestOptions(t *testing.T) {
	for name, c := range map[string]struct {
		option exyron.Option
		change func(j *exyron.Job, now time.Time)
	}{
		"Queue":              {exyron.Queue("other"), func(j *exyron.Job, _ time.Time) { j.Queue = "other" }},
		"Priority":           {exyron.Priority(7), func(j *exyron.Job, _ time.Time) { j.Priority = 7 }},
		"lowest Priority":    {exyron.Priority(math.MinInt32), func(j *exyron.Job, _ time.Time) { j.Priority = -2147483648 }},
		"highest Priority":   {exyron.Priority(math.MaxInt32), func(j *exyron.Job, _ time.Time) { j.Priority = 2147483647 }},
		"MaxAttempts":        {exyron.MaxAttempts(9), func(j *exyron.Job, _ time.Time) { j.MaxAttempts = 9 }},
		"MaxAttempts 0":      {exyron.MaxAttempts(0), func(j *exyron.Job, _ time.Time) { j.MaxAttempts = 0 }},
		"Timeout":            {exyron.Timeout(time.Hour), func(j *exyron.Job, _ time.Time) { j.Timeout = time.Hour }},
		"Timeout 0":          {exyron.Timeout(0), func(j *exyron.Job, _ time.Time) { j.Timeout = 0 }},
		"BackoffKind":        {exyron.BackoffKind(exyron.BackoffFixed), func(j *exyron.Job, _ time.Time) { j.Backoff = "fixed" }},
		"BackoffKind linear": {exyron.BackoffKind(exyron.BackoffLinear), func(j *exyron.Job, _ time.Time) { j.Backoff = "linear" }},
		"BackoffBase":        {exyron.BackoffBase(time.Minute), func(j *exyron.Job, _ time.Time) { j.BackoffBase = new(time.Minute) }},
		"BackoffBase 0":      {exyron.BackoffBase(0), func(j *exyron.Job, _ time.Time) { j.BackoffBase = new(time.Duration) }},
		"BackoffCap":         {exyron.BackoffCap(time.Minute), func(j *exyron.Job, _ time.Time) { j.BackoffCap = new(time.Minute) }},
		"BackoffCap 0":       {exyron.BackoffCap(0), func(j *exyron.Job, _ time.Time) { j.BackoffCap = new(time.Duration) }},
		"BackoffJitter":      {exyron.BackoffJitter(false), func(j *exyron.Job, _ time.Time) { j.BackoffJitter = new(false) }},
		"BackoffJitter on":   {exyron.BackoffJitter(true), func(j *exyron.Job, _ time.Time) { j.BackoffJitter = new(true) }},
		"Delay": {exyron.Delay(time.Hour), func(j *exyron.Job, now time.Time) {
			j.RunAt, j.Status = now.Add(time.Hour), exyron.StatusScheduled
		}},
		"Delay 0": {exyron.Delay(0), func(*exyron.Job, time.Time) {}},
		"At": {exyron.At(time.UnixMilli(4_000_000_000_000)), func(j *exyron.Job, _ time.Time) {
			j.RunAt, j.Status = time.UnixMilli(4_000_000_000_000).UTC(), exyron.StatusScheduled
		}},
		// As in Node: the time is kept, but the job does not wait.
		"At in the past": {exyron.At(time.UnixMilli(1000)), func(j *exyron.Job, _ time.Time) { j.RunAt = time.UnixMilli(1000).UTC() }},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ofTask := newJob(t, exyron.NewTask[string, exyron.None]("mail", c.option))
				ofJob := newJob(t, exyron.NewTask[string, exyron.None]("mail"), c.option)
				for _, job := range []*exyron.Job{ofTask, ofJob} {
					want := exyron.NewJob("mail", []byte(`"in"`))
					want.ID = job.ID
					c.change(want, time.Now().UTC())
					if !reflect.DeepEqual(job, want) {
						t.Errorf("the job is\n%+v, not\n%+v", job, want)
					}
				}
			})
		})
	}
}

func TestOptionsOfAJobWin(t *testing.T) {
	at := time.UnixMilli(4_000_000_000_000).UTC()
	task := exyron.NewTask[string, exyron.None]("mail",
		exyron.Queue("a"), exyron.Priority(1), exyron.MaxAttempts(1), exyron.Timeout(1*time.Second),
		exyron.BackoffKind(exyron.BackoffFixed), exyron.BackoffBase(1), exyron.BackoffCap(1), exyron.BackoffJitter(false),
		exyron.Delay(time.Hour))

	job := newJob(t, task, exyron.Queue("b"), exyron.Priority(2), exyron.MaxAttempts(2), exyron.Timeout(2*time.Second),
		exyron.BackoffKind(exyron.BackoffLinear), exyron.BackoffBase(2), exyron.BackoffCap(2), exyron.BackoffJitter(true),
		exyron.At(at))
	if job.Queue != "b" || job.Priority != 2 || job.MaxAttempts != 2 || job.Timeout != 2*time.Second ||
		job.Backoff != exyron.BackoffLinear || *job.BackoffBase != 2 || *job.BackoffCap != 2 || !*job.BackoffJitter ||
		!job.RunAt.Equal(at) {
		t.Errorf("an option of the task won: %+v", job)
	}

	if job := newJob(t, task); job.Queue != "a" || job.Priority != 1 || job.Status != exyron.StatusScheduled {
		t.Errorf("the options of a job changed the task: %+v", job)
	}
	if job := newJob(t, task, exyron.Priority(5), exyron.Priority(6)); job.Priority != 6 {
		t.Errorf("the first option won: %v", job.Priority)
	}
	late := exyron.NewTask[string, exyron.None]("mail", exyron.At(at))
	if job := newJob(t, late, exyron.Delay(0)); !job.RunAt.IsZero() || job.Status != exyron.StatusPending {
		t.Errorf("Delay(0) did not undo At: %+v", job)
	}
	if job := newJob(t, late, exyron.Delay(time.Minute)); time.Until(job.RunAt) > time.Minute+time.Millisecond {
		t.Errorf("Delay did not replace At: %+v", job)
	}
}

func TestDefaults(t *testing.T) {
	task := exyron.NewTask[string, exyron.None]("mail",
		exyron.Queue("a"), exyron.Priority(1), exyron.MaxAttempts(1), exyron.Timeout(1), exyron.Delay(time.Hour),
		exyron.BackoffKind(exyron.BackoffFixed), exyron.BackoffBase(1), exyron.BackoffCap(1), exyron.BackoffJitter(false))
	job := newJob(t, task, exyron.Priority(3), exyron.Defaults(), exyron.MaxAttempts(8))
	want := exyron.NewJob("mail", []byte(`"in"`))
	want.ID, want.CreatedAt, want.MaxAttempts = job.ID, job.CreatedAt, 8
	if !reflect.DeepEqual(job, want) {
		t.Errorf("the job is\n%+v, not\n%+v", job, want)
	}
	if _, err := task.NewJob("in", exyron.Priority(math.MaxInt), exyron.Defaults()); err == nil {
		t.Error("Defaults hides an option that is wrong")
	}
}

func TestRefusedOptions(t *testing.T) {
	for name, c := range map[string]struct {
		option exyron.Option
		want   error
		text   string
	}{
		"no option":              {nil, exyron.ErrInvalidJob, "nil"},
		"an empty queue":         {exyron.Queue(""), exyron.ErrInvalidQueue, "empty"},
		"a queue named job":      {exyron.Queue("job"), exyron.ErrInvalidQueue, `"job"`},
		"a queue named lock":     {exyron.Queue("lock"), exyron.ErrInvalidQueue, `"lock"`},
		"a queue not in UTF-8":   {exyron.Queue("\xff"), exyron.ErrInvalidJob, "queue"},
		"a priority too high":    {exyron.Priority(math.MaxInt32 + 1), exyron.ErrInvalidJob, "2147483648"},
		"a priority too low":     {exyron.Priority(math.MinInt32 - 1), exyron.ErrInvalidJob, "-2147483649"},
		"a negative delay":       {exyron.Delay(-1), exyron.ErrInvalidJob, "-1ns"},
		"no time":                {exyron.At(time.Time{}), exyron.ErrInvalidJob, "not set"},
		"a time after the last":  {exyron.At(time.UnixMilli(8_640_000_000_000_001)), exyron.ErrInvalidJob, "275760"},
		"a time out of reach":    {exyron.At(time.Unix(math.MaxInt64/2, 0)), exyron.ErrInvalidJob, "year"},
		"a time before 1970":     {exyron.At(time.UnixMilli(-8_640_000_000_000_001)), exyron.ErrInvalidJob, "year"},
		"negative attempts":      {exyron.MaxAttempts(-1), exyron.ErrInvalidJob, "-1"},
		"too many attempts":      {exyron.MaxAttempts(math.MaxInt), exyron.ErrInvalidJob, "2147483647"},
		"a negative timeout":     {exyron.Timeout(-time.Second), exyron.ErrInvalidJob, "-1s"},
		"an unknown backoff":     {exyron.BackoffKind("custom"), exyron.ErrInvalidJob, `"custom"`},
		"no backoff":             {exyron.BackoffKind(""), exyron.ErrInvalidJob, `""`},
		"a negative backoff":     {exyron.BackoffBase(-time.Second), exyron.ErrInvalidJob, "base"},
		"a negative backoff cap": {exyron.BackoffCap(-time.Second), exyron.ErrInvalidJob, "cap"},
	} {
		t.Run(name, func(t *testing.T) {
			store := &adds{Storage: memstore.New()}
			client := newClient(t, store)
			good := exyron.NewTask[string, exyron.None]("mail")
			wrong := exyron.NewTask[string, exyron.None]("mail", c.option)
			check := func(what string, err error) {
				t.Helper()
				if !errors.Is(err, c.want) || !strings.Contains(err.Error(), c.text) || !strings.Contains(err.Error(), "mail") {
					t.Errorf("%s returned %v", what, err)
				}
			}
			_, err := good.NewJob("in", c.option)
			check("NewJob with the option", err)
			job, err := good.Enqueue(t.Context(), client, "in", c.option, exyron.Priority(1))
			check("Enqueue with the option", err)
			if job != nil {
				t.Errorf("Enqueue returned the job %+v", job)
			}
			_, err = wrong.Enqueue(t.Context(), client, "in", exyron.Defaults())
			check("Enqueue for the task", err)
			check("Handle", exyron.Handle(newWorker(t, store, exyron.WorkerConfig{}), wrong, exyron.NoResult(send)))
			if len(store.calls) > 0 {
				t.Errorf("the store was called with %v", store.calls)
			}
		})
	}
}

// A job is never due before the time that was asked for.
func TestTimesAreRoundedUp(t *testing.T) {
	at := time.Unix(4_000_000_000, 1)
	if job := newJob(t, exyron.NewTask[string, exyron.None]("mail"), exyron.At(at)); job.RunAt.UnixNano() != 4_000_000_000_001_000_000 {
		t.Errorf("RunAt is %v", job.RunAt)
	}
	for range 100 {
		before := time.Now()
		job := newJob(t, exyron.NewTask[string, exyron.None]("mail"), exyron.Delay(time.Second))
		after := time.Now()
		if job.RunAt.Before(before.Add(time.Second)) || job.RunAt.After(after.Add(time.Second+time.Millisecond)) || job.RunAt.Nanosecond()%1e6 != 0 {
			t.Fatalf("a job made between %v and %v is due at %v", before, after, job.RunAt)
		}
	}
}

// Whoever changes a job does not change the task or another job.
func TestJobsShareNothing(t *testing.T) {
	task := exyron.NewTask[string, exyron.None]("mail",
		exyron.BackoffBase(time.Second), exyron.BackoffCap(time.Second), exyron.BackoffJitter(true))
	first := newJob(t, task)
	*first.BackoffBase, *first.BackoffCap, *first.BackoffJitter, first.Payload[1] = 0, 0, false, 'X'
	if job := newJob(t, task); *job.BackoffBase != time.Second || *job.BackoffCap != time.Second || !*job.BackoffJitter || string(job.Payload) != `"in"` {
		t.Errorf("a job got the changes of another one: %+v", job)
	}
}
