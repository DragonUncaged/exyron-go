package exyron_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"sync"
	"testing"

	exyron "github.com/DragonUncaged/exyron-go"
	"github.com/DragonUncaged/exyron-go/memstore"
)

// adds is a store that writes down the calls of Enqueue. It hides that the store can pause.
type adds struct {
	exyron.Storage
	calls [][]string // the names of the jobs
	after error      // returned although the jobs were added
}

func (s *adds) Enqueue(ctx context.Context, jobs ...*exyron.Job) error {
	var names []string
	for _, job := range jobs {
		names = append(names, job.Name)
	}
	s.calls = append(s.calls, names)
	if err := s.Storage.Enqueue(ctx, jobs...); err != nil {
		return err
	}
	return s.after
}

func newClient(t *testing.T, store exyron.Storage, middleware ...exyron.EnqueueMiddleware) *exyron.Client {
	t.Helper()
	client, err := exyron.NewClient(store, exyron.ClientConfig{Middleware: middleware})
	if err != nil {
		t.Fatal(err)
	}
	return client
}

func TestNewClient(t *testing.T) {
	if _, err := exyron.NewClient(nil, exyron.ClientConfig{}); err == nil {
		t.Error("a client without a store was made")
	}
	for name, middleware := range map[string]exyron.EnqueueMiddleware{
		"a nil middleware":              nil,
		"a middleware that returns nil": func(exyron.EnqueueFunc) exyron.EnqueueFunc { return nil },
	} {
		if _, err := exyron.NewClient(memstore.New(), exyron.ClientConfig{Middleware: []exyron.EnqueueMiddleware{middleware}}); err == nil {
			t.Errorf("%s was taken", name)
		}
	}
}

func TestEnqueueOne(t *testing.T) {
	store := memstore.New()
	client := newClient(t, store)
	job, err := exyron.NewTask[resize, resized]("image").Enqueue(t.Context(), client, resize{"a", 1}, exyron.Priority(2))
	if err != nil {
		t.Fatal(err)
	}
	stored, err := client.Job(t.Context(), job.ID)
	if err != nil || stored.Name != "image" || stored.Priority != 2 || string(stored.Payload) != `{"url":"a","width":1}` {
		t.Errorf("the stored job is %+v, %v", stored, err)
	}
	if _, err := client.Job(t.Context(), "none"); !errors.Is(err, exyron.ErrJobNotFound) {
		t.Errorf("Job for an unknown id returned %v", err)
	}
	// The store is not the client's to close.
	if _, err := store.Claim(t.Context(), "image", 1); err != nil {
		t.Error(err)
	}
}

func TestEnqueueSeveral(t *testing.T) {
	store := &adds{Storage: memstore.New()}
	client := newClient(t, store)
	image, err := exyron.NewTask[resize, resized]("image").NewJob(resize{})
	if err != nil {
		t.Fatal(err)
	}
	mail := newJob(t, exyron.NewTask[string, exyron.None]("mail"))
	if err := client.Enqueue(t.Context(), image, mail); err != nil {
		t.Fatal(err)
	}
	if err := client.Enqueue(t.Context()); err != nil {
		t.Errorf("without jobs, Enqueue returned %v", err)
	}
	if len(store.calls) != 1 || !slices.Equal(store.calls[0], []string{"image", "mail"}) {
		t.Errorf("the calls of the store are %v", store.calls)
	}
}

func TestEnqueueChecksAllJobsFirst(t *testing.T) {
	task := exyron.NewTask[string, exyron.None]("mail")
	for name, c := range map[string]struct {
		spoil func(jobs []*exyron.Job)
		want  error
		text  string
	}{
		"a wrong job":            {func(jobs []*exyron.Job) { jobs[2].MaxAttempts = -1 }, exyron.ErrInvalidJob, "job 3 of 3"},
		"a wrong queue":          {func(jobs []*exyron.Job) { jobs[1].Queue = "lock" }, exyron.ErrInvalidQueue, "job 2 of 3"},
		"a nil job":              {func(jobs []*exyron.Job) { jobs[1] = nil }, exyron.ErrInvalidJob, "job 2 of 3"},
		"a job that comes twice": {func(jobs []*exyron.Job) { jobs[2] = jobs[0] }, exyron.ErrInvalidJob, "job 3 of 3: invalid job: it has the same ID as job 1"},
	} {
		store := &adds{Storage: memstore.New()}
		client := newClient(t, store)
		jobs := []*exyron.Job{newJob(t, task), newJob(t, task), newJob(t, task)}
		c.spoil(jobs)
		if err := client.Enqueue(t.Context(), jobs...); !errors.Is(err, c.want) || !strings.Contains(err.Error(), c.text) {
			t.Errorf("%s: Enqueue returned %v", name, err)
		}
		if len(store.calls) > 0 {
			t.Errorf("%s: the store was called", name)
		}
	}
	if err := newClient(t, memstore.New()).Enqueue(t.Context(), nil...); err != nil {
		t.Error(err)
	}
	if err := newClient(t, memstore.New()).Enqueue(t.Context(), (*exyron.Job)(nil)); !errors.Is(err, exyron.ErrInvalidJob) {
		t.Errorf("Enqueue of a nil job returned %v", err)
	}
}

// After an error that leaves the effect open, the same job can be added again, and is there once.
func TestAddAgain(t *testing.T) {
	store := &adds{Storage: memstore.New(), after: io.ErrUnexpectedEOF}
	client := newClient(t, store)
	task := exyron.NewTask[string, exyron.None]("mail")
	job, err := task.Enqueue(t.Context(), client, "in")
	if !errors.Is(err, io.ErrUnexpectedEOF) || job == nil {
		t.Fatalf("Enqueue returned %v, %v", job, err)
	}
	store.after = nil
	if err := client.Enqueue(t.Context(), job); !errors.Is(err, exyron.ErrJobExists) {
		t.Errorf("the second try returned %v", err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	late, err := task.Enqueue(ctx, client, "in")
	if !errors.Is(err, context.Canceled) || late == nil {
		t.Fatalf("with an ended context, Enqueue returned %v, %v", late, err)
	}
	if err := client.Enqueue(t.Context(), late); err != nil {
		t.Error(err)
	}
	claims, err := store.Claim(t.Context(), "mail", 10)
	if err != nil || len(claims) != 2 {
		t.Errorf("the store has %d jobs, %v", len(claims), err)
	}
}

// note is a middleware that writes down when it is made and called.
func note(log *[]string, name string) exyron.EnqueueMiddleware {
	return func(next exyron.EnqueueFunc) exyron.EnqueueFunc {
		*log = append(*log, "make "+name)
		return func(ctx context.Context, jobs []*exyron.Job) error {
			*log = append(*log, fmt.Sprintf("%s %d", name, len(jobs)))
			err := next(ctx, jobs)
			*log = append(*log, fmt.Sprintf("%s %v", name, err))
			return err
		}
	}
}

func TestEnqueueMiddlewareOrder(t *testing.T) {
	var log []string
	store := &adds{Storage: memstore.New()}
	client := newClient(t, store, note(&log, "a"), note(&log, "b"))
	task := exyron.NewTask[string, exyron.None]("mail")
	if _, err := task.Enqueue(t.Context(), client, "in"); err != nil {
		t.Fatal(err)
	}
	if err := client.Enqueue(t.Context(), newJob(t, task), newJob(t, task)); err != nil {
		t.Fatal(err)
	}
	store.after = errDown
	if _, err := task.Enqueue(t.Context(), client, "in"); !errors.Is(err, errDown) {
		t.Errorf("Enqueue returned %v", err)
	}
	want := []string{
		"make b", "make a",
		"a 1", "b 1", "b <nil>", "a <nil>",
		"a 2", "b 2", "b <nil>", "a <nil>",
		"a 1", "b 1", "b the store is down", "a the store is down",
	}
	if !slices.Equal(log, want) {
		t.Errorf("the calls are %q", log)
	}
}

func TestEnqueueMiddlewareChangesJobs(t *testing.T) {
	store := memstore.New()
	client := newClient(t, store, func(next exyron.EnqueueFunc) exyron.EnqueueFunc {
		return func(ctx context.Context, jobs []*exyron.Job) error {
			for _, job := range jobs {
				job.Meta = []byte(`{"by":"test"}`)
			}
			return next(ctx, jobs)
		}
	})
	job, err := exyron.NewTask[string, exyron.None]("mail").Enqueue(t.Context(), client, "in")
	if err != nil {
		t.Fatal(err)
	}
	stored, err := client.Job(t.Context(), job.ID)
	if err != nil || string(stored.Meta) != `{"by":"test"}` || string(job.Meta) != string(stored.Meta) {
		t.Errorf("the job is %+v and stored as %+v, %v", job, stored, err)
	}
}

func TestEnqueueMiddlewareRefusesJobs(t *testing.T) {
	store := &adds{Storage: memstore.New()}
	client := newClient(t, store, func(exyron.EnqueueFunc) exyron.EnqueueFunc {
		return func(context.Context, []*exyron.Job) error { return errDown }
	})
	if _, err := exyron.NewTask[string, exyron.None]("mail").Enqueue(t.Context(), client, "in"); !errors.Is(err, errDown) {
		t.Errorf("Enqueue returned %v", err)
	}
	if len(store.calls) > 0 {
		t.Error("the store was called")
	}
}

// What a middleware does to the jobs is checked like what the caller gives.
func TestJobsAreCheckedAfterTheMiddleware(t *testing.T) {
	for name, spoil := range map[string]func(jobs []*exyron.Job){
		"a broken payload": func(jobs []*exyron.Job) { jobs[1].Payload = []byte("{") },
		"a nil job":        func(jobs []*exyron.Job) { jobs[1] = nil },
		"the same ID":      func(jobs []*exyron.Job) { jobs[1].ID = jobs[0].ID },
	} {
		store := &adds{Storage: memstore.New()}
		client := newClient(t, store, func(next exyron.EnqueueFunc) exyron.EnqueueFunc {
			return func(ctx context.Context, jobs []*exyron.Job) error {
				spoil(jobs)
				return next(ctx, jobs)
			}
		})
		task := exyron.NewTask[string, exyron.None]("mail")
		err := client.Enqueue(t.Context(), newJob(t, task), newJob(t, task))
		if !errors.Is(err, exyron.ErrInvalidJob) || !strings.Contains(err.Error(), "after the middleware: job 2 of 2") {
			t.Errorf("%s: Enqueue returned %v", name, err)
		}
		if len(store.calls) > 0 {
			t.Errorf("%s: the store was called", name)
		}
	}
}

func TestClientPauses(t *testing.T) {
	store := memstore.New()
	client, other := newClient(t, store), newClient(t, store)
	step := func(what string, got bool, err error, want bool) {
		t.Helper()
		if err != nil || got != want {
			t.Errorf("%s returned %v, %v", what, got, err)
		}
	}
	paused, err := client.Paused(t.Context(), "mail")
	step("Paused", paused, err, false)
	changed, err := client.Pause(t.Context(), "mail")
	step("Pause", changed, err, true)
	changed, err = other.Pause(t.Context(), "mail")
	step("a second Pause", changed, err, false)
	paused, err = other.Paused(t.Context(), "mail")
	step("Paused", paused, err, true)
	if _, err := exyron.NewTask[string, exyron.None]("mail").Enqueue(t.Context(), client, "in"); err != nil {
		t.Errorf("while the queue is paused, Enqueue returned %v", err)
	}
	changed, err = other.Resume(t.Context(), "mail")
	step("Resume", changed, err, true)
	changed, err = client.Resume(t.Context(), "mail")
	step("a second Resume", changed, err, false)
}

func TestClientPauseErrors(t *testing.T) {
	for _, c := range []struct {
		store exyron.Storage
		queue string
		want  error
	}{
		{&adds{Storage: memstore.New()}, "mail", errors.ErrUnsupported},
		{memstore.New(), "", exyron.ErrInvalidQueue},
		{memstore.New(), "lock", exyron.ErrInvalidQueue},
	} {
		client := newClient(t, c.store)
		for name, call := range map[string]func(context.Context, string) (bool, error){
			"Pause": client.Pause, "Resume": client.Resume, "Paused": client.Paused,
		} {
			if _, err := call(t.Context(), c.queue); !errors.Is(err, c.want) {
				t.Errorf("%s of %q returned %v", name, c.queue, err)
			}
		}
	}
}

// A client and a task may be used by many goroutines at once.
func TestClientConcurrently(t *testing.T) {
	store := memstore.New()
	client := newClient(t, store, func(next exyron.EnqueueFunc) exyron.EnqueueFunc {
		return func(ctx context.Context, jobs []*exyron.Job) error { return next(ctx, jobs) }
	})
	task := exyron.NewTask[string, exyron.None]("mail", exyron.BackoffBase(1))
	var group sync.WaitGroup
	for range 8 {
		group.Go(func() {
			for range 50 {
				job, err := task.Enqueue(t.Context(), client, "in", exyron.Priority(1))
				if err != nil {
					t.Error(err)
					return
				}
				*job.BackoffBase = 2
				if _, err := client.Job(t.Context(), job.ID); err != nil {
					t.Error(err)
				}
				if _, err := client.Paused(t.Context(), "mail"); err != nil {
					t.Error(err)
				}
			}
		})
	}
	group.Wait()
	if claims, err := store.Claim(t.Context(), "mail", 1000); err != nil || len(claims) != 400 {
		t.Errorf("the store has %d jobs, %v", len(claims), err)
	}
}
