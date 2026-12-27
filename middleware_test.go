package exyron_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	exyron "github.com/DragonUncaged/exyron-go"
	"github.com/DragonUncaged/exyron-go/memstore"
)

// trace is a middleware that writes down when it is made and what comes out of next.
func trace(log *[]string, name string) exyron.Middleware {
	return func(next exyron.Handler) exyron.Handler {
		*log = append(*log, "make "+name)
		return func(ctx context.Context, job *exyron.Job) (json.RawMessage, error) {
			*log = append(*log, name+" before")
			result, err := next(ctx, job)
			*log = append(*log, fmt.Sprintf("%s after %s %v", name, result, err))
			return result, err
		}
	}
}

func TestMiddlewareOrder(t *testing.T) {
	var log []string
	chain := []exyron.Middleware{trace(&log, "a"), trace(&log, "b")}
	with(t, waits, exyron.WorkerConfig{Middleware: chain}, func(b *bench) {
		chain[0] = nil // The worker has a copy.
		b.handle("work", func(context.Context, *exyron.Job) (json.RawMessage, error) {
			log = append(log, "handler")
			return json.RawMessage("1"), nil
		})
		b.add(nil, nil)
		b.start()
		b.clean()
	})
	once := []string{"a before", "b before", "handler", "b after 1 <nil>", "a after 1 <nil>"}
	if want := slices.Concat([]string{"make b", "make a"}, once, once); !slices.Equal(log, want) {
		t.Errorf("the calls are %q", log)
	}
}

// seen runs one job through a middleware and returns what came out of next.
func seen(t *testing.T, payload string, handle func(b *bench)) (result json.RawMessage, err error) {
	t.Helper()
	spy := func(next exyron.Handler) exyron.Handler {
		return func(ctx context.Context, job *exyron.Job) (json.RawMessage, error) {
			result, err = next(ctx, job)
			return result, err
		}
	}
	with(t, waits, exyron.WorkerConfig{Middleware: []exyron.Middleware{spy}}, func(b *bench) {
		handle(b)
		b.add(func(j *exyron.Job) { j.Payload = json.RawMessage(payload) })
		b.start()
		b.clean()
	})
	return result, err
}

func TestMiddlewareSeesTheOutcome(t *testing.T) {
	typed := func(f func(context.Context, resize) (resized, error)) func(*bench) {
		return func(b *bench) {
			if err := exyron.Handle(b.worker, exyron.NewTask[resize, resized]("work"), f); err != nil {
				b.Fatal(err)
			}
		}
	}
	result, err := seen(t, "{}", typed(func(context.Context, resize) (resized, error) { return resized{5}, nil }))
	if string(result) != `{"bytes":5}` || err != nil {
		t.Errorf("for a result, next returned %s, %v", result, err)
	}
	if _, err = seen(t, "{}", typed(func(context.Context, resize) (resized, error) { return resized{}, errDown })); !errors.Is(err, errDown) {
		t.Errorf("for an error, next returned %v", err)
	}
	if _, err = seen(t, "[]", typed(resizeNothing)); !errors.Is(err, exyron.ErrInvalidJob) {
		t.Errorf("for a payload that does not fit, next returned %v", err)
	}
	_, err = seen(t, "{}", typed(func(context.Context, resize) (resized, error) { panic("oh") }))
	if panicked, ok := errors.AsType[*exyron.PanicError](err); !ok || panicked.Value != "oh" || len(panicked.Stack) == 0 {
		t.Errorf("for a panic, next returned %v", err)
	}
}

func resizeNothing(context.Context, resize) (resized, error) { return resized{}, nil }

func TestMiddlewareDecidesTheOutcome(t *testing.T) {
	for name, c := range map[string]struct {
		middleware exyron.Middleware
		status     exyron.Status
		result     string
		reason     string
	}{
		"another result": {func(next exyron.Handler) exyron.Handler {
			return func(ctx context.Context, job *exyron.Job) (json.RawMessage, error) {
				_, err := next(ctx, job)
				return json.RawMessage("2"), err
			}
		}, exyron.StatusCompleted, "2", ""},
		"a permanent error": {func(next exyron.Handler) exyron.Handler {
			return func(ctx context.Context, job *exyron.Job) (json.RawMessage, error) {
				return nil, exyron.Permanent(errDown)
			}
		}, exyron.StatusDead, "", errDown.Error()},
		"a panic": {func(next exyron.Handler) exyron.Handler {
			return func(ctx context.Context, job *exyron.Job) (json.RawMessage, error) { panic("oh") }
		}, exyron.StatusPending, "", "panic: oh"},
		"another payload": {func(next exyron.Handler) exyron.Handler {
			return func(ctx context.Context, job *exyron.Job) (json.RawMessage, error) {
				job.Payload = json.RawMessage("7")
				return next(ctx, job)
			}
		}, exyron.StatusCompleted, "7", ""},
	} {
		t.Run(name, func(t *testing.T) {
			with(t, waits, exyron.WorkerConfig{Middleware: []exyron.Middleware{c.middleware}}, func(b *bench) {
				b.handle("work", func(_ context.Context, job *exyron.Job) (json.RawMessage, error) { return job.Payload, nil })
				id := b.add(nil)[0]
				b.start()
				job := b.job(id)
				if job.Status != c.status || string(job.Result) != c.result || (job.Error != nil) != (c.reason != "") ||
					(job.Error != nil && job.Error.Message != c.reason) {
					t.Errorf("the job is %+v, %+v", job, job.Error)
				}
				b.clean()
			})
		})
	}
}

// A middleware that waits, for example for a turn, does not start a handler whose time is over.
func TestMiddlewareAfterTheTimeLimit(t *testing.T) {
	var got error
	wait := func(next exyron.Handler) exyron.Handler {
		return func(ctx context.Context, job *exyron.Job) (json.RawMessage, error) {
			<-ctx.Done()
			var result json.RawMessage
			result, got = next(ctx, job)
			return result, got
		}
	}
	with(t, waits, exyron.WorkerConfig{Middleware: []exyron.Middleware{wait}}, func(b *bench) {
		b.handle("work", func(context.Context, *exyron.Job) (json.RawMessage, error) {
			t.Error("the handler was called")
			return nil, nil
		})
		id := b.add(func(j *exyron.Job) { j.Timeout = time.Second })[0]
		b.start()
		b.pass(time.Second)
		b.is(id, exyron.StatusPending, 2)
		if !errors.Is(got, exyron.ErrJobTimeout) {
			t.Errorf("next returned %v", got)
		}
		b.clean()
	})
}

func TestRefusedMiddleware(t *testing.T) {
	_, err := exyron.NewWorker(memstore.New(), exyron.WorkerConfig{Queues: map[string]int{"work": 1}, Middleware: []exyron.Middleware{nil}})
	if err == nil {
		t.Error("a nil middleware was taken")
	}
	empty := func(exyron.Handler) exyron.Handler { return nil }
	worker := newWorker(t, memstore.New(), exyron.WorkerConfig{Middleware: []exyron.Middleware{empty}})
	if err := worker.Handle("work", ok); err == nil {
		t.Error("a middleware that returns nil was taken")
	}
}
