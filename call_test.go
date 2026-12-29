package exyron_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"testing"
	"time"

	exyron "github.com/DragonUncaged/exyron-go"
	"github.com/DragonUncaged/exyron-go/memstore"
)

// eachWay runs a test with a client whose store can wait for a job, and with one that has to read
// the job again and again.
func eachWay(t *testing.T, config exyron.WorkerConfig, test func(b *bench, client *exyron.Client)) {
	t.Helper()
	for name, way := range map[string]func(*tap) exyron.Storage{
		"the store waits": func(s *tap) exyron.Storage { return s.Store },
		"it only reads":   func(s *tap) exyron.Storage { return polled{s} },
	} {
		t.Run(name, func(t *testing.T) {
			with(t, waits, config, func(b *bench) { test(b, newClient(b.T, way(b.store))) })
		})
	}
}

// callError returns the CallError in an error, which has to be there.
func (b *bench) callError(err error, added bool) *exyron.CallError {
	b.Helper()
	failed, ok := errors.AsType[*exyron.CallError](err)
	if !ok || failed.Job == nil || failed.Added != added {
		b.Fatalf("the error is %#v, want a CallError with the job and Added %t", err, added)
	}
	if !strings.Contains(err.Error(), failed.Job.ID) {
		b.Errorf("the error does not name the job: %v", err)
	}
	return failed
}

func TestCallWaitsThroughOtherRuns(t *testing.T) {
	eachWay(t, exyron.WorkerConfig{}, func(b *bench, client *exyron.Client) {
		task := exyron.NewTask[resize, resized]("work", exyron.BackoffJitter(false))
		err := exyron.Handle(b.worker, task, func(ctx context.Context, in resize) (resized, error) {
			if job, _ := exyron.JobFromContext(ctx); job.Attempt < 3 {
				return resized{}, io.EOF
			}
			return resized{Bytes: int64(in.Width)}, nil
		})
		if err != nil {
			b.Fatal(err)
		}
		b.start()
		began := time.Now()
		out, err := task.Call(b.Context(), client, resize{Width: 7})
		if err != nil || out.Bytes != 7 {
			b.Errorf("Call returned %+v, %v", out, err)
		}
		if took := time.Since(began); took < 3*time.Second || took > 4*time.Second {
			b.Errorf("the call took %v, but the runs are 1 and 2 seconds apart", took)
		}
		b.clean()
	})
}

func TestCallOfAJobThatDies(t *testing.T) {
	eachWay(t, exyron.WorkerConfig{}, func(b *bench, client *exyron.Client) {
		b.handle("work", func(context.Context, *exyron.Job) (json.RawMessage, error) {
			return nil, exyron.Permanent(errors.New("no such file"))
		})
		b.start()
		_, err := exyron.NewTask[string, string]("work").Call(b.Context(), client, "in")
		b.is(b.callError(err, true).Job.ID, exyron.StatusDead, 1)
		reason, ok := errors.AsType[*exyron.JobError](err)
		if !ok || reason.Message != "no such file" || !strings.Contains(err.Error(), "is dead: no such file") {
			b.Errorf("the error is %v with the reason %+v", err, reason)
		}
		b.clean()
	})
}

func TestCallThatGivesUp(t *testing.T) {
	eachWay(t, exyron.WorkerConfig{}, func(b *bench, client *exyron.Client) {
		task := exyron.NewTask[string, string]("work")
		ctx, cancel := context.WithTimeout(b.Context(), time.Minute)
		defer cancel()
		_, err := task.Call(ctx, client, "in")
		if !errors.Is(err, context.DeadlineExceeded) || time.Since(b.store.began) != time.Minute {
			b.Errorf("after %v the error is %v", time.Since(b.store.began), err)
		}
		id := b.callError(err, true).Job.ID
		b.is(id, exyron.StatusPending, 1)
		if looks := len(b.store.made("Job")); looks > 62 {
			b.Errorf("the job was read %d times in a minute", looks)
		}

		b.handle("work", func(context.Context, *exyron.Job) (json.RawMessage, error) { return json.RawMessage(`"out"`), nil })
		b.start()
		for range 2 { // The second time it has ended already.
			if out, err := task.Await(b.Context(), client, id); err != nil || out != "out" {
				b.Errorf("Await returned %q, %v", out, err)
			}
		}
		b.clean()
	})
}

func TestCallThatMayHaveAdded(t *testing.T) {
	store := &adds{Storage: memstore.New(), after: errDown}
	client := newClient(t, store)
	_, err := exyron.NewTask[string, string]("work").Call(t.Context(), client, "in")
	failed, ok := errors.AsType[*exyron.CallError](err)
	if !ok || failed.Added || !errors.Is(err, errDown) || !strings.Contains(err.Error(), "may not have been added") {
		t.Fatalf("the error is %#v", err)
	}
	if len(store.calls) != 1 {
		t.Errorf("Call made %d calls of Enqueue", len(store.calls))
	}
	if err := client.Enqueue(t.Context(), failed.Job); !errors.Is(err, exyron.ErrJobExists) {
		t.Errorf("adding the job again returned %v", err)
	}
}

func TestCallWithoutAJob(t *testing.T) {
	store := &adds{Storage: memstore.New()}
	client := newClient(t, store)
	_, err := exyron.NewTask[checked, string]("work").Call(t.Context(), client, checked{})
	if _, ok := errors.AsType[*exyron.CallError](err); ok || !errors.Is(err, errWidth) || len(store.calls) > 0 {
		t.Errorf("for an invalid input the error is %#v", err)
	}
	if _, err := (exyron.Task[string, string]{}).Await(t.Context(), client, "id"); !errors.Is(err, exyron.ErrInvalidJob) {
		t.Errorf("without a name, Await returned %v", err)
	}
}

func TestCallInAHandler(t *testing.T) {
	config := exyron.WorkerConfig{Queues: map[string]int{"work": 2, "other": 1}}
	eachWay(t, config, func(b *bench, client *exyron.Client) {
		inner := exyron.NewTask[string, string]("inner", exyron.Queue("work"))
		b.handle("inner", func(_ context.Context, job *exyron.Job) (json.RawMessage, error) { return job.Payload, nil })
		b.handle("work", func(ctx context.Context, _ *exyron.Job) (json.RawMessage, error) {
			ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
			defer cancel()
			_, err := inner.Call(ctx, client, "same")
			if _, ok := errors.AsType[*exyron.CallError](err); ok || err == nil || !strings.Contains(err.Error(), "same queue") {
				b.Errorf("a call for the queue of the handler returned %#v", err)
			}
			if out, err := inner.Call(ctx, client, "other", exyron.Queue("other")); err != nil || out != "other" {
				b.Errorf("a call for another queue returned %q, %v", out, err)
			}
			job, err := inner.Enqueue(ctx, client, "free")
			if err != nil {
				return nil, err
			}
			if out, err := inner.Await(ctx, client, job.ID); err != nil || out != "free" {
				b.Errorf("Await returned %q, %v", out, err)
			}
			return nil, nil
		})
		b.start()
		if _, err := exyron.NewTask[string, exyron.None]("work").Call(b.Context(), client, "in"); err != nil {
			b.Error(err)
		}
		if done, _ := eventsOf[exyron.JobCompleted](b); len(done) != 3 {
			b.Errorf("%d jobs were completed, want 3", len(done))
		}
		b.clean()
	})
}

func TestManyCalls(t *testing.T) {
	config := exyron.WorkerConfig{Queues: map[string]int{"work": 50}}
	eachWay(t, config, func(b *bench, client *exyron.Client) {
		task := exyron.NewTask[int, int]("work")
		err := exyron.Handle(b.worker, task, func(_ context.Context, in int) (int, error) {
			time.Sleep(10 * time.Millisecond)
			return 2 * in, nil
		})
		if err != nil {
			b.Fatal(err)
		}
		b.start()
		var calls sync.WaitGroup
		for in := range 1000 {
			calls.Go(func() {
				if out, err := task.Call(b.Context(), client, in); err != nil || out != 2*in {
					b.Errorf("the call with %d returned %d, %v", in, out, err)
				}
			})
		}
		calls.Wait()
		b.clean() // with fails if a goroutine is left.
	})
}

func TestAwaitErrors(t *testing.T) {
	eachWay(t, exyron.WorkerConfig{}, func(b *bench, client *exyron.Client) {
		task := exyron.NewTask[string, string]("work")
		if _, err := task.Await(b.Context(), client, "none"); !errors.Is(err, exyron.ErrJobNotFound) || time.Since(b.store.began) > 0 {
			b.Errorf("after %v the error for an unknown id is %v", time.Since(b.store.began), err)
		}
		id := b.add(nil)[0]
		closing := time.AfterFunc(5*time.Second, func() { _ = b.store.Close() })
		defer closing.Stop()
		if _, err := task.Await(b.Context(), client, id); !errors.Is(err, exyron.ErrStoreClosed) {
			b.Errorf("when the store is closed the error is %v", err)
		}
	})
}

func TestClientAwait(t *testing.T) {
	eachWay(t, exyron.WorkerConfig{}, func(b *bench, client *exyron.Client) {
		if _, err := client.Await(b.Context(), "none"); !errors.Is(err, exyron.ErrJobNotFound) {
			b.Errorf("for an unknown id the error is %v", err)
		}
		b.handle("work", func(_ context.Context, job *exyron.Job) (json.RawMessage, error) {
			if string(job.Payload) == "null" {
				return nil, exyron.Permanent(errors.New("no input"))
			}
			return job.Payload, nil
		})
		ids := b.add(nil, func(job *exyron.Job) { job.Payload = json.RawMessage(`"in"`) })
		ctx, cancel := context.WithTimeout(b.Context(), time.Minute)
		defer cancel()
		if _, err := client.Await(ctx, ids[0]); !errors.Is(err, context.DeadlineExceeded) || time.Since(b.store.began) != time.Minute {
			b.Errorf("without a worker, after %v the error is %v", time.Since(b.store.began), err)
		}

		b.start()
		dead, err := client.Await(b.Context(), ids[0])
		if err != nil || dead.Status != exyron.StatusDead || dead.Error == nil || dead.Error.Message != "no input" {
			b.Errorf("for a job that was given up, Await returned %+v, %v", dead, err)
		}
		for range 2 { // The second time it has ended already.
			done, err := client.Await(b.Context(), ids[1])
			if err != nil || done.ID != ids[1] || done.Status != exyron.StatusCompleted || string(done.Result) != `"in"` {
				b.Errorf("for a completed job, Await returned %+v, %v", done, err)
			}
		}
		b.clean()
	})
}

func TestAwaitWhileTheStoreIsDown(t *testing.T) {
	with(t, waits, exyron.WorkerConfig{}, func(b *bench) {
		client := newClient(b.T, polled{b.store})
		task := exyron.NewTask[exyron.None, exyron.None]("work")
		id := b.add(nil)[0]
		b.store.set(failing("Job"), nil)
		ctx, cancel := context.WithTimeout(b.Context(), 10*time.Second)
		defer cancel()
		_, err := task.Await(ctx, client, id)
		if !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), errDown.Error()) {
			b.Errorf("the error is %v", err)
		}
		back := time.AfterFunc(5*time.Second, func() { b.store.set(nil, nil) })
		defer back.Stop()
		b.handle("work", ok)
		b.start()
		if _, err := task.Await(b.Context(), client, id); err != nil {
			b.Error(err)
		}
		b.clean()
	})
}

// fixed is a store with one job, which can be in a state that only another program leaves behind.
type fixed struct {
	exyron.Storage
	job exyron.Job
}

func (s fixed) Job(context.Context, string) (*exyron.Job, error) { return &s.job, nil }

func await[Out any](t *testing.T, job exyron.Job) (Out, error) {
	t.Helper()
	job.ID, job.Name = "id", "work"
	return exyron.NewTask[string, Out]("work").Await(t.Context(), newClient(t, fixed{memstore.New(), job}), "id")
}

func TestStoredResults(t *testing.T) {
	fits := func(what string, ok bool, err error) {
		if !ok || err != nil {
			t.Errorf("%s: the result is wrong, or there is the error %v", what, err)
		}
	}
	completed := func(result string) exyron.Job {
		return exyron.Job{Status: exyron.StatusCompleted, Result: json.RawMessage(result)}
	}
	object, err := await[resized](t, completed(`{"bytes":5,"new":1}`))
	fits("an object", object.Bytes == 5, err)
	pointer, err := await[*resized](t, completed("null"))
	fits("null for a pointer", pointer == nil, err)
	pointer, err = await[*resized](t, completed(""))
	fits("no result for a pointer", pointer == nil, err)
	anything, err := await[any](t, completed(""))
	fits("no result for an any", anything == nil, err)
	_, err = await[exyron.None](t, completed(`{"bytes":5}`))
	fits("a result that nobody wants", true, err)

	for _, result := range []string{"", "null", " null "} {
		if _, err := await[resized](t, completed(result)); err == nil || !strings.Contains(err.Error(), "does not fit exyron_test.resized") {
			t.Errorf("for the result %q the error is %v", result, err)
		}
	}
	number, err := await[int](t, completed(`"text"`))
	if _, ok := errors.AsType[*json.UnmarshalTypeError](err); !ok || number != 0 || !strings.Contains(err.Error(), `"id"`) {
		t.Errorf("for a text as a number, Await returned %d, %v", number, err)
	}
}

func TestStoredFailures(t *testing.T) {
	_, err := await[string](t, exyron.Job{
		Status: exyron.StatusFailed, Result: json.RawMessage(`"old"`),
		Error: &exyron.JobError{Message: "no mail server", Code: new("ECONNREFUSED")},
	})
	reason, ok := errors.AsType[*exyron.JobError](err)
	if !ok || reason.Message != "no mail server" || reason.Code == nil || *reason.Code != "ECONNREFUSED" {
		t.Errorf("the error is %v with the reason %+v", err, reason)
	}
	_, err = await[string](t, exyron.Job{Status: exyron.StatusDead})
	if reason, ok := errors.AsType[*exyron.JobError](err); !ok || reason.Message != "" || fmt.Sprint(err) != `job "id" is dead: no reason is stored` {
		t.Errorf("without a reason the error is %v", err)
	}

	client := newClient(t, fixed{memstore.New(), exyron.Job{ID: "id", Name: "other", Status: exyron.StatusCompleted}})
	if _, err := exyron.NewTask[string, exyron.None]("work").Await(t.Context(), client, "id"); err == nil || !strings.Contains(err.Error(), `"other"`) {
		t.Errorf("for a job of another task the error is %v", err)
	}
}
