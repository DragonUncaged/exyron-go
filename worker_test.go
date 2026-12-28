package exyron_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"runtime"
	"runtime/metrics"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	exyron "github.com/DragonUncaged/exyron-go"
	"github.com/DragonUncaged/exyron-go/memstore"
)

func TestWrongUseIsAnError(t *testing.T) {
	store := memstore.New()
	for name, c := range map[string]struct {
		store  exyron.Storage
		config exyron.WorkerConfig
		want   string
	}{
		"no store":         {nil, exyron.WorkerConfig{Queues: map[string]int{"a": 1}}, "needs a store"},
		"no queue":         {store, exyron.WorkerConfig{}, "at least one queue"},
		"no name":          {store, exyron.WorkerConfig{Queues: map[string]int{"": 1}}, "it is empty"},
		"a forbidden name": {store, exyron.WorkerConfig{Queues: map[string]int{"job": 1}}, "invalid queue name"},
		"no slot":          {store, exyron.WorkerConfig{Queues: map[string]int{"a": 0}}, "at least one slot"},
		"negative timeout": {store, exyron.WorkerConfig{Queues: map[string]int{"a": 1}, ShutdownTimeout: -1}, "negative"},
	} {
		if _, err := exyron.NewWorker(c.store, c.config); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: the error is %v", name, err)
		}
	}

	with(t, waits, exyron.WorkerConfig{}, func(b *bench) {
		fails := func(what string, err error) {
			if err == nil {
				b.Errorf("%s is no error", what)
			}
		}
		fails("running without a handler", b.worker.Run(b.Context()))
		fails("a handler without a name", b.worker.Handle("", ok))
		fails("a nil handler", b.worker.Handle("work", nil))
		b.handle("work", ok) // The failed Run does not count.
		fails("a second handler for a name", b.worker.Handle("work", ok))
		b.start()
		fails("a handler while the worker runs", b.worker.Handle("late", ok))
		fails("a second Run", b.worker.Run(b.Context()))
		b.clean()
		fails("a Run after the end", b.worker.Run(b.Context()))
	})
}

func TestConfigIsCopied(t *testing.T) {
	queues := map[string]int{"work": 1}
	with(t, waits, exyron.WorkerConfig{Queues: queues}, func(b *bench) {
		queues["work"], queues["other"] = 0, 5
		b.handle("work", ok)
		b.start()
		b.is(b.add(nil)[0], exyron.StatusCompleted, 1)
		b.clean()
	})
}

type panicsInAs struct{}

func (e panicsInAs) Error() string { return "As panicked" }
func (e panicsInAs) As(any) bool   { panic(e) }

type panicsInUnwrap struct{}

func (e panicsInUnwrap) Error() string { return "Unwrap panicked" }
func (e panicsInUnwrap) Unwrap() error { panic(e) }

type panicsInError struct{}

func (e panicsInError) Error() string { panic(e) }

func TestOutcomes(t *testing.T) {
	type outcome struct {
		handler exyron.Handler
		change  func(*exyron.Job)
		status  exyron.Status
		delay   time.Duration // before the next run
		message string        // of the stored error; contained in it
		result  string
	}
	fails := func(err error) exyron.Handler {
		return func(context.Context, *exyron.Job) (json.RawMessage, error) { return json.RawMessage("1"), err }
	}
	panics := func(err error) exyron.Handler {
		return func(context.Context, *exyron.Job) (json.RawMessage, error) { panic(err) }
	}
	last := func(job *exyron.Job) { job.MaxAttempts = 1 }
	var typedNil *json.SyntaxError // Its Error method panics.
	for name, c := range map[string]outcome{
		"a result":                     {handler: func(context.Context, *exyron.Job) (json.RawMessage, error) { return json.RawMessage(`{"a":1}`), nil }, status: exyron.StatusCompleted, result: `{"a":1}`},
		"no result":                    {handler: ok, status: exyron.StatusCompleted},
		"an error":                     {handler: fails(io.EOF), status: exyron.StatusPending, delay: time.Second, message: "EOF"},
		"the last error":               {handler: fails(io.EOF), change: last, status: exyron.StatusDead, message: "EOF"},
		"a permanent error":            {handler: fails(fmt.Errorf("no: %w", exyron.Permanent(io.EOF))), status: exyron.StatusDead, message: "no: EOF"},
		"an error without a text":      {handler: fails(errors.New("")), status: exyron.StatusPending, delay: time.Second, message: "Error"},
		"another run":                  {handler: fails(exyron.RetryAfter(time.Minute, nil)), change: last, status: exyron.StatusPending, delay: time.Minute},
		"a panic":                      {handler: func(context.Context, *exyron.Job) (json.RawMessage, error) { panic("oh no") }, status: exyron.StatusPending, delay: time.Second, message: "panic: oh no"},
		"a panic with nil":             {handler: func(context.Context, *exyron.Job) (json.RawMessage, error) { panic(nil) }, status: exyron.StatusPending, delay: time.Second, message: "panic called with nil"}, //nolint:govet // on purpose
		"an error that panics":         {handler: fails(typedNil), status: exyron.StatusPending, delay: time.Second, message: "panic: runtime error"},
		"return with panicking As":     {handler: fails(panicsInAs{}), status: exyron.StatusPending, delay: time.Second, message: "panic: As panicked"},
		"panic with panicking As":      {handler: panics(panicsInAs{}), status: exyron.StatusPending, delay: time.Second, message: "panic: As panicked"},
		"return with panicking Unwrap": {handler: fails(panicsInUnwrap{}), status: exyron.StatusPending, delay: time.Second, message: "panic: Unwrap panicked"},
		"panic with panicking Unwrap":  {handler: panics(panicsInUnwrap{}), status: exyron.StatusPending, delay: time.Second, message: "panic: Unwrap panicked"},
		"return with panicking Error":  {handler: fails(panicsInError{}), status: exyron.StatusPending, delay: time.Second, message: "could not format value"},
		"panic with panicking Error":   {handler: panics(panicsInError{}), status: exyron.StatusPending, delay: time.Second, message: "could not format value"},
		"Goexit":                       {handler: func(context.Context, *exyron.Job) (json.RawMessage, error) { runtime.Goexit(); return nil, nil }, status: exyron.StatusPending, delay: time.Second, message: "runtime.Goexit"},
		"a result not in JSON":         {handler: func(context.Context, *exyron.Job) (json.RawMessage, error) { return json.RawMessage("{"), nil }, status: exyron.StatusPending, delay: time.Second, message: "a result that cannot be stored"},
		"a result not in UTF-8":        {handler: func(context.Context, *exyron.Job) (json.RawMessage, error) { return json.RawMessage("\"\xff\""), nil }, change: last, status: exyron.StatusDead, message: "a result that cannot be stored"},
	} {
		t.Run(name, func(t *testing.T) {
			with(t, waits, exyron.WorkerConfig{}, func(b *bench) {
				broken := true
				b.handle("work", func(ctx context.Context, job *exyron.Job) (json.RawMessage, error) {
					if !broken {
						return nil, nil
					}
					return c.handler(ctx, job)
				})
				b.start()
				began := time.Now()
				id := b.add(c.change)[0]
				synctest.Wait()
				job := b.job(id)
				if job.Status != c.status || string(job.Result) != c.result {
					b.Errorf("the job is %s with the result %q", job.Status, job.Result)
				}
				if message := job.Error; (message == nil) != (c.message == "") || message != nil && !strings.Contains(message.Message, c.message) {
					b.Errorf("the stored error is %+v", message)
				}
				if n := len(b.store.made("Complete")); c.status != exyron.StatusCompleted && n != 0 {
					b.Errorf("the store got the outcome of a run that failed as a success")
				}
				if delay := job.RunAt.Sub(began); c.status == exyron.StatusPending && delay != c.delay {
					b.Errorf("the next run is after %v, not %v", delay, c.delay)
				}

				// The slot works on: it runs the next job, and this one again.
				broken = false
				b.is(b.add(nil)[0], exyron.StatusCompleted, 1)
				if c.status == exyron.StatusPending {
					b.pass(c.delay)
					b.is(id, exyron.StatusCompleted, 2)
				}
				b.clean()
			})
		})
	}
}

// A store can refuse a result that is valid JSON. The run has failed then.
func TestResultThatTheStoreRefuses(t *testing.T) {
	with(t, waits, exyron.WorkerConfig{}, func(b *bench) {
		b.handle("work", ok)
		b.store.set(func(_ context.Context, c *call) error {
			if c.name == "Complete" {
				return fmt.Errorf("%w: too large", exyron.ErrInvalidJob)
			}
			return nil
		}, nil)
		b.start()
		id := b.add(func(job *exyron.Job) { job.MaxAttempts = 1 })[0]
		b.is(id, exyron.StatusDead, 1)
		if message := b.job(id).Error.Message; !strings.Contains(message, "too large") {
			b.Errorf("the reason is %q", message)
		}
		if n := len(b.store.made("Complete")); n != 1 {
			b.Errorf("the worker tried %d times", n)
		}
		b.clean()
	})
}

func TestEventsOfARun(t *testing.T) {
	with(t, waits, exyron.WorkerConfig{}, func(b *bench) {
		b.handle("work", func(_ context.Context, job *exyron.Job) (json.RawMessage, error) {
			if job.Attempt < 3 {
				panic(io.EOF)
			}
			return nil, exyron.Permanent(io.EOF)
		})
		b.start()
		id := b.add(nil)[0]
		b.pass(time.Minute)
		b.sees("JobStarted", "JobRetried", "JobStarted", "JobRetried", "JobStarted", "JobDead")
		retried, _ := eventsOf[exyron.JobRetried](b)
		if want := (exyron.JobInfo{ID: id, Queue: "work", Name: "work", Attempt: 2}); retried[1].JobInfo != want {
			b.Errorf("the event is about %+v", retried[1].JobInfo)
		}
		var panicked *exyron.PanicError
		if !errors.As(retried[1].Err, &panicked) || !errors.Is(retried[1].Err, io.EOF) || !strings.Contains(string(panicked.Stack), "TestEventsOfARun") {
			b.Errorf("the error of a panic is %v, without its value or stack", retried[1].Err)
		}
		if retried[0].Delay != time.Second || retried[1].Delay != 2*time.Second {
			b.Errorf("the delays are %v and %v", retried[0].Delay, retried[1].Delay)
		}
		if dead, _ := eventsOf[exyron.JobDead](b); !errors.Is(dead[0].Err, io.EOF) || dead[0].Attempt != 3 {
			b.Errorf("the last event is %+v", dead[0])
		}
		b.clean()
	})
}

// The Node version does the same, with the same text.
func TestJobWithoutHandlerDies(t *testing.T) {
	with(t, waits, exyron.WorkerConfig{}, func(b *bench) {
		b.handle("work", ok)
		b.start()
		id := b.add(func(job *exyron.Job) { job.Name = "unknown" })[0]
		b.is(id, exyron.StatusDead, 1)
		if message := b.job(id).Error.Message; message != `No handler registered for job "unknown"` {
			b.Errorf("the reason is %q", message)
		}
		b.sees("JobDead")
		b.is(b.add(nil)[0], exyron.StatusCompleted, 1)
		b.clean()
	})
}

type contextKey struct{}

func TestContextOfAHandler(t *testing.T) {
	with(t, waits, exyron.WorkerConfig{}, func(b *bench) {
		b.handle("work", func(ctx context.Context, job *exyron.Job) (json.RawMessage, error) {
			if ctx.Value(contextKey{}) != "value" {
				b.Error("the context lacks the values of the one of Run")
			}
			deadline, limited := ctx.Deadline()
			if limited != (job.Timeout > 0) || limited && time.Until(deadline) != job.Timeout {
				b.Errorf("with a limit of %v, the deadline is in %v", job.Timeout, time.Until(deadline))
			}
			// What a handler does to its job changes nothing for the worker.
			*job = exyron.Job{ID: "other", Queue: "other"}
			return nil, nil
		})
		ctx, stop := context.WithCancel(context.WithValue(b.Context(), contextKey{}, "value"))
		b.stop = stop
		go func() { b.result <- b.worker.Run(ctx) }()
		for _, id := range b.add(nil, func(job *exyron.Job) { job.Timeout = 0 }) {
			b.is(id, exyron.StatusCompleted, 1)
		}
		b.clean()
	})
}

func TestTimeLimit(t *testing.T) {
	for name, stubborn := range map[string]bool{"a handler that stops": false, "a handler that goes on": true} {
		t.Run(name, func(t *testing.T) {
			with(t, waits, exyron.WorkerConfig{Queues: map[string]int{"work": 2}}, func(b *bench) {
				var cause error
				b.handle("work", func(ctx context.Context, _ *exyron.Job) (json.RawMessage, error) {
					<-ctx.Done()
					cause = context.Cause(ctx)
					if stubborn {
						time.Sleep(time.Minute)
					}
					return json.RawMessage(`"late"`), nil
				})
				b.handle("slow", func(context.Context, *exyron.Job) (json.RawMessage, error) {
					time.Sleep(time.Second)
					return nil, nil
				})
				slow := func(job *exyron.Job) { job.Name = "slow" }
				b.start()
				id := b.add(func(job *exyron.Job) { job.Timeout, job.MaxAttempts = 10*time.Second, 1 })[0]
				b.pass(10*time.Second - 1)
				b.is(id, exyron.StatusActive, 1)
				b.pass(1)
				b.is(id, exyron.StatusDead, 1)
				if !errors.Is(cause, exyron.ErrJobTimeout) {
					b.Errorf("the cause is %v", cause)
				}
				job := b.job(id)
				if job.Error.Message != exyron.ErrJobTimeout.Error() || job.Result != nil {
					b.Errorf("the job has the error %q and the result %s", job.Error.Message, job.Result)
				}
				// Both slots are free at once.
				for _, id := range b.add(slow, slow) {
					b.is(id, exyron.StatusActive, 1)
				}
				b.pass(time.Minute)
				b.is(id, exyron.StatusDead, 1) // What the handler returned late is ignored.
				b.sees("JobStarted", "JobDead", "JobStarted", "JobStarted", "JobCompleted", "JobCompleted")
				b.clean()
			})
		})
	}
}

// A handler that was left behind can still panic or end its goroutine. That concerns nobody.
func TestLateEndOfAHandler(t *testing.T) {
	for name, end := range map[string]func(){"panic": func() { panic("late") }, "Goexit": runtime.Goexit} {
		t.Run(name, func(t *testing.T) {
			with(t, waits, exyron.WorkerConfig{}, func(b *bench) {
				b.handle("work", func(context.Context, *exyron.Job) (json.RawMessage, error) {
					time.Sleep(time.Minute)
					end()
					return nil, nil
				})
				b.handle("quick", ok)
				b.start()
				id := b.add(func(job *exyron.Job) { job.MaxAttempts = 1 })[0]
				b.pass(2 * time.Minute)
				b.is(id, exyron.StatusDead, 1)
				b.sees("JobStarted", "JobDead", "QueueBlocked", "QueueUnblocked")
				b.is(b.add(func(job *exyron.Job) { job.Name = "quick" })[0], exyron.StatusCompleted, 1)
				b.clean()
			})
		})
	}
}

// TestHandlersThatGoOn is about handlers that ignore their context: the queue goes on until as
// many are left as it has slots.
func TestHandlersThatGoOn(t *testing.T) {
	with(t, waits, exyron.WorkerConfig{Queues: map[string]int{"work": 2, "other": 1}}, func(b *bench) {
		release := make(chan struct{})
		b.handle("work", func(context.Context, *exyron.Job) (json.RawMessage, error) {
			<-release
			return nil, nil
		})
		b.handle("quick", ok)
		b.start()
		quick := func(job *exyron.Job) { job.Name = "quick" }
		stuck := func(job *exyron.Job) { job.Timeout, job.MaxAttempts = time.Second, 1 }

		b.add(stuck)
		b.pass(time.Second)
		b.is(b.add(quick)[0], exyron.StatusCompleted, 1)
		b.add(stuck)
		b.pass(time.Second)
		waiting := b.add(quick)[0]
		b.pass(time.Second)
		b.is(waiting, exyron.StatusPending, 1)
		if n := len(b.store.made("Release")); n != 0 {
			b.Errorf("the worker took a job of the blocked queue and gave it back, %d times", n)
		}
		other := b.add(func(job *exyron.Job) { job.Name, job.Queue = "quick", "other" })[0]
		b.is(other, exyron.StatusCompleted, 1)
		if blocked, times := eventsOf[exyron.QueueBlocked](b); len(blocked) != 1 || blocked[0] != (exyron.QueueBlocked{Queue: "work", Handlers: 2}) || times[0] != 3*time.Second {
			b.Errorf("the reports are %+v at %v", blocked, times)
		}
		b.pass(time.Hour)
		if blocked, _ := eventsOf[exyron.QueueBlocked](b); len(blocked) != 1 {
			b.Errorf("there are %d reports for one time", len(blocked))
		}
		b.is(waiting, exyron.StatusPending, 1)

		release <- struct{}{}
		b.is(waiting, exyron.StatusCompleted, 1)
		if unblocked, _ := eventsOf[exyron.QueueUnblocked](b); len(unblocked) != 1 {
			b.Errorf("there are %d reports of the end", len(unblocked))
		}
		release <- struct{}{}
		b.clean()
	})
}

func TestJobStartedCallbackCountsTowardTimeout(t *testing.T) {
	with(t, waits, exyron.WorkerConfig{OnEvent: func(e exyron.Event) {
		if started, ok := e.(exyron.JobStarted); ok && started.Name == "work" {
			time.Sleep(2 * time.Millisecond)
		}
	}}, func(b *bench) {
		b.handle("work", func(context.Context, *exyron.Job) (json.RawMessage, error) {
			b.Error("the handler ran after the timeout")
			return nil, nil
		})
		b.handle("quick", ok)
		id := b.add(func(job *exyron.Job) {
			job.Timeout = time.Millisecond
			job.MaxAttempts = 3
		})[0]
		next := b.add(func(job *exyron.Job) { job.Name = "quick" })[0]
		b.start()
		b.pass(10 * time.Second)
		b.is(id, exyron.StatusDead, 3)
		b.is(next, exyron.StatusCompleted, 1)
		dead, _ := eventsOf[exyron.JobDead](b)
		if len(dead) != 1 || dead[0].ID != id || !errors.Is(dead[0].Err, exyron.ErrJobTimeout) {
			b.Errorf("the dead-letter events are %+v", dead)
		}
		b.clean()
	})
}

func TestClaimArrivesWhileQueueBecomesBlocked(t *testing.T) {
	with(t, waits, exyron.WorkerConfig{Queues: map[string]int{"work": 2}}, func(b *bench) {
		releaseHandlers := make(chan struct{})
		defer close(releaseHandlers)
		b.handle("work", func(context.Context, *exyron.Job) (json.RawMessage, error) {
			<-releaseHandlers
			return nil, nil
		})
		b.handle("quick", ok)
		returnClaim := make(chan struct{})
		claimed := 0
		b.store.set(nil, func(_ context.Context, c *call) error {
			if c.name == "ClaimWait" && len(c.ids) > 0 {
				claimed += len(c.ids)
				if claimed == 3 {
					<-returnClaim
				}
			}
			return nil
		})
		b.start()
		stuck := func(job *exyron.Job) { job.Timeout, job.MaxAttempts = time.Second, 1 }
		b.add(stuck)
		b.pass(time.Second)
		b.add(stuck)
		synctest.Wait()
		id := b.add(func(job *exyron.Job) { job.Name = "quick" })[0]
		b.is(id, exyron.StatusActive, 1)
		b.pass(time.Second)
		close(returnClaim)
		b.is(id, exyron.StatusPending, 1)
		b.stop()
	})
}

// A handler that stops when it is asked to is never reported, not even with one slot.
func TestPromptHandlerDoesNotBlock(t *testing.T) {
	with(t, waits, exyron.WorkerConfig{}, func(b *bench) {
		b.handle("work", obedient)
		b.start()
		b.add(func(job *exyron.Job) { job.Timeout = time.Second })
		b.pass(time.Minute)
		b.sees("JobStarted", "JobRetried", "JobStarted", "JobRetried", "JobStarted", "JobDead")
		b.clean()
	})
}

func TestClaimsOnlyForFreeSlots(t *testing.T) {
	for name, k := range map[string]kind{"waits": waits, "polls": polls} {
		t.Run(name, func(t *testing.T) {
			with(t, k, exyron.WorkerConfig{Queues: map[string]int{"work": 3}}, func(b *bench) {
				running, most := 0, 0
				step := make(chan struct{})
				b.handle("work", func(context.Context, *exyron.Job) (json.RawMessage, error) {
					b.mu.Lock()
					running++
					most = max(most, running)
					b.mu.Unlock()
					<-step
					b.mu.Lock()
					running--
					b.mu.Unlock()
					return nil, nil
				})
				long := func(job *exyron.Job) { job.Timeout = time.Hour }
				list := b.add(long, long, long, long, long, long, long)
				b.start()
				b.pass(time.Minute)
				for i, id := range list {
					if want := []exyron.Status{exyron.StatusActive, exyron.StatusPending}[min(i/3, 1)]; b.job(id).Status != want {
						b.Errorf("job %d is %s", i, b.job(id).Status)
					}
				}
				close(step)
				b.pass(time.Minute)
				for _, id := range list {
					b.is(id, exyron.StatusCompleted, 1)
				}
				if most != 3 {
					b.Errorf("%d jobs ran at a time", most)
				}
				b.clean()
			})
		})
	}
}

// One queue has no free slot and one has a claim that hangs, and a third one still works.
func TestQueuesDoNotHoldUpEachOther(t *testing.T) {
	with(t, polls, exyron.WorkerConfig{Queues: map[string]int{"full": 1, "hangs": 1, "work": 1}}, func(b *bench) {
		b.store.set(func(ctx context.Context, c *call) error {
			if c.name == "Claim" && c.queue == "hangs" {
				<-ctx.Done()
				return ctx.Err()
			}
			return nil
		}, nil)
		b.handle("slow", obedient)
		b.handle("work", ok)
		for range 100 {
			b.add(func(job *exyron.Job) { job.Queue, job.Name, job.Timeout = "full", "slow", time.Hour })
		}
		b.start()
		for range 100 {
			id := b.add(nil)[0]
			b.pass(time.Second)
			b.is(id, exyron.StatusCompleted, 1)
		}
		if _, err := b.end(); !errors.As(err, new(*exyron.ShutdownError)) {
			b.Errorf("Run returned %v", err)
		}
	})
}

// started returns how many goroutines the program has started so far.
func started() uint64 {
	sample := []metrics.Sample{{Name: "/sched/goroutines-created:goroutines"}}
	metrics.Read(sample)
	return sample[0].Value.Uint64()
}

// Running a job starts no goroutine, not even one that is gone soon.
func TestGoroutinesAreFixed(t *testing.T) {
	for name, k := range map[string]kind{"waits": waits, "chains": chains} {
		t.Run(name, func(t *testing.T) {
			with(t, k, exyron.WorkerConfig{Queues: map[string]int{"work": 10}}, func(b *bench) {
				b.handle("work", func(context.Context, *exyron.Job) (json.RawMessage, error) {
					time.Sleep(time.Millisecond)
					return nil, nil
				})
				before := started()
				b.start()
				if n := started() - before; n < 10 {
					b.Fatalf("only %d goroutines are counted", n)
				}
				before = started()
				for range 1000 {
					b.add(nil)
				}
				b.pass(time.Second)
				if n := started() - before; n > 100 { // The Go runtime needs a few.
					b.Errorf("%d goroutines were started for 1000 jobs", n)
				}
				if done, _ := eventsOf[exyron.JobCompleted](b); len(done) != 1000 {
					b.Errorf("%d jobs were completed", len(done))
				}
				b.clean()
			})
		})
	}
}

func TestPanicInOnEvent(t *testing.T) {
	var log strings.Builder
	defer slog.SetDefault(slog.Default())
	slog.SetDefault(slog.New(slog.NewTextHandler(&log, nil)))
	defer func() {
		if strings.Count(log.String(), "OnEvent panicked") != 6 ||
			strings.Count(log.String(), "could not format value") != 3 ||
			!strings.Contains(log.String(), "TestPanicInOnEvent") {
			t.Errorf("the log is %q", log.String())
		}
	}()
	for name, abuse := range map[string]func(){
		"panic":                func() { panic("oh no") },
		"panic with bad error": func() { panic(panicsInError{}) },
		"Goexit":               runtime.Goexit,
	} {
		t.Run(name, func(t *testing.T) {
			with(t, waits, exyron.WorkerConfig{OnEvent: func(e exyron.Event) {
				if _, completed := e.(exyron.JobCompleted); completed {
					abuse()
				}
			}}, func(b *bench) {
				b.handle("work", ok)
				b.start()
				for range 3 {
					b.is(b.add(nil)[0], exyron.StatusCompleted, 1)
				}
				b.clean()
			})
		})
	}
}

// An event in every place of the worker that ends its goroutine costs no slot.
func TestGoexitInEveryEvent(t *testing.T) {
	with(t, waits, exyron.WorkerConfig{OnEvent: func(e exyron.Event) {
		if _, completed := e.(exyron.JobCompleted); !completed {
			runtime.Goexit()
		}
	}}, func(b *bench) {
		b.handle("work", ok)
		b.start()
		id := b.add(nil)[0]
		b.is(id, exyron.StatusPending, 2) // It failed, since its handler was never called.
		b.store.set(failing("Complete", "Fail", "Confirm", "Recover", "Promote", "Paused", "ClaimWait"), nil)
		b.pass(10 * time.Minute)
		b.is(id, exyron.StatusPending, 2)
		b.store.set(nil, nil)
		for _, pause := range []func(context.Context, string) (bool, error){b.store.Pause, b.store.Resume} {
			if _, err := pause(b.Context(), "work"); err != nil {
				b.Fatal(err)
			}
			b.pass(time.Minute)
		}
		b.is(id, exyron.StatusDead, 3)
		b.clean()
	})
}
