package exyron_test

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	exyron "github.com/DragonUncaged/exyron-go"
)

// callLimit is how long a worker gives one call of the store.
const callLimit = 10 * time.Second

// noted is what a hook of the store noted about the call that it kept until the context of the
// call ended.
type noted struct {
	contexts []context.Context // of all calls with the name, in their order
	took     time.Duration
	at       time.Duration // of the end, from the start of the test
	left     time.Duration // until the deadline, when the call began
	err      error
	cause    error
	value    any
}

type held struct {
	mu sync.Mutex
	noted
}

func (h *held) get() noted {
	h.mu.Lock()
	defer h.mu.Unlock()
	s := h.noted
	s.contexts = slices.Clone(s.contexts)
	return s
}

// keep returns a hook that keeps the call with this name and number, counted from 0, until its
// context ends, and returns the error of the context. The other calls go on at once.
func (h *held) keep(b *bench, name string, number int) func(context.Context, *call) error {
	return func(ctx context.Context, c *call) error {
		if c.name != name {
			return nil
		}
		h.mu.Lock()
		mine := len(h.contexts) == number
		h.contexts = append(h.contexts, ctx)
		h.mu.Unlock()
		if !mine {
			return nil
		}
		began := time.Now()
		deadline, limited := ctx.Deadline()
		if err := ctx.Err(); err != nil || !limited {
			b.Errorf("the context of %s begins with the error %v, and has a deadline: %v", name, err, limited)
		}
		<-ctx.Done()
		h.mu.Lock()
		defer h.mu.Unlock()
		h.took, h.at, h.left = time.Since(began), time.Since(b.store.began), deadline.Sub(began)
		h.err, h.cause, h.value = ctx.Err(), context.Cause(ctx), ctx.Value(contextKey{})
		return ctx.Err()
	}
}

// A call that the store does not answer ends after 10 seconds, as one whose deadline has passed,
// and the worker goes on.
func TestCallsOfTheStoreHaveATimeLimit(t *testing.T) {
	for _, c := range []struct {
		kind kind
		name string
	}{
		{polls, "Claim"},
		{waits, "ClaimWait"},
		{waits, "Complete"},
		{chains, "CompleteAndClaim"},
		{waits, "Promote"},
		{waits, "Recover"},
		{waits, "Paused"},
		{waits, "Confirm"},
	} {
		t.Run(c.name, func(t *testing.T) {
			with(t, c.kind, exyron.WorkerConfig{Queues: map[string]int{"work": 2}}, func(b *bench) {
				b.handle("work", ok)
				b.handle("long", obedient)
				var h held
				b.store.set(h.keep(b, c.name, 0), nil)
				ctx, stop := context.WithCancel(context.WithValue(b.Context(), contextKey{}, "value"))
				b.stop = stop
				go func() { b.result <- b.worker.Run(ctx) }()
				// One job to complete, and one that goes on, so that there is a claim to confirm.
				first := b.add(nil, func(job *exyron.Job) { long(job); job.Name = "long" })[0]
				b.pass(time.Minute)

				got := h.get()
				if got.took != callLimit || got.left != callLimit {
					b.Errorf("the call ended after %v, and its deadline was %v away", got.took, got.left)
				}
				if !errors.Is(got.err, context.DeadlineExceeded) || !errors.Is(got.cause, context.DeadlineExceeded) {
					b.Errorf("the context ended with the error %v and the cause %v", got.err, got.cause)
				}
				if got.value != "value" {
					b.Errorf("the context has the value %v of the context of Run", got.value)
				}
				second := b.add(nil)[0]
				b.pass(time.Second)
				b.is(first, exyron.StatusCompleted, 1)
				b.is(second, exyron.StatusCompleted, 1)
				_, _ = b.end()
			})
		})
	}
}

// A call ends at once when the worker does no more calls of its kind, as one that was canceled.
func TestCallsOfTheStoreEndWithTheirTime(t *testing.T) {
	for _, c := range []struct {
		kind kind
		name string
		// later is how long after the stop the worker gives up calls of this kind, with 2 seconds
		// for the shutdown. Run returns when the call does.
		later time.Duration
	}{
		{waits, "ClaimWait", 0},
		{waits, "Promote", 0},
		{waits, "Recover", 0},
		{waits, "Paused", 0},
		{polls, "Claim", 2 * time.Second},    // the time for a claim to bring jobs
		{waits, "Complete", 6 * time.Second}, // the shutdown, and then 1 second and 3 seconds more
	} {
		t.Run(c.name, func(t *testing.T) {
			with(t, c.kind, exyron.WorkerConfig{ShutdownTimeout: 2 * time.Second}, func(b *bench) {
				b.handle("work", ok)
				var h held
				b.store.set(h.keep(b, c.name, 0), nil)
				b.start()
				b.add(nil)
				b.pass(time.Second)
				stopped := time.Since(b.store.began)
				took, _ := b.end()

				got := h.get()
				if got.at != stopped+c.later || took != c.later {
					b.Errorf("the call ended %v after the stop, and Run after %v", got.at-stopped, took)
				}
				if !errors.Is(got.err, context.Canceled) || !errors.Is(got.cause, context.Canceled) {
					b.Errorf("the context ended with the error %v and the cause %v", got.err, got.cause)
				}
			})
		})
	}
}

// The worker uses the context of a call again for the next one. Each call still has its own 10
// seconds.
func TestTimeLimitIsOfOneCall(t *testing.T) {
	// The first call returns shortly before its time is up, and the second one begins then.
	t.Run("a call that returns in time", func(t *testing.T) {
		with(t, waits, exyron.WorkerConfig{}, func(b *bench) {
			b.handle("work", ok)
			var h held
			keep := h.keep(b, "Complete", 1)
			var slow atomic.Bool
			slow.Store(true)
			b.store.set(func(ctx context.Context, c *call) error {
				if c.name == "Complete" && slow.CompareAndSwap(true, false) {
					defer time.Sleep(callLimit - time.Millisecond)
				}
				return keep(ctx, c)
			}, nil)
			b.start()
			list := b.add(nil, nil)
			b.pass(time.Minute)

			got := h.get()
			if len(got.contexts) < 2 || got.contexts[0] != got.contexts[1] {
				b.Fatal("the second call got another context than the first, so this test shows nothing")
			}
			if got.took != callLimit || !errors.Is(got.err, context.DeadlineExceeded) {
				b.Errorf("the second call ended after %v with the error %v", got.took, got.err)
			}
			for _, id := range list {
				b.is(id, exyron.StatusCompleted, 1)
			}
			b.clean()
		})
	})

	// The time of the first call is up at the moment when it returns. Whether its context has
	// ended by then or not, the second call needs one that goes on for 10 seconds.
	t.Run("a call that returns when its time is up", func(t *testing.T) {
		with(t, waits, exyron.WorkerConfig{}, func(b *bench) {
			b.handle("work", ok)
			var h held
			var slow atomic.Bool
			slow.Store(true)
			b.store.set(h.keep(b, "Complete", 1), func(_ context.Context, c *call) error {
				if c.name == "Complete" && slow.CompareAndSwap(true, false) {
					time.Sleep(callLimit)
				}
				return nil
			})
			b.start()
			list := b.add(nil, nil)
			b.pass(time.Minute)

			got := h.get()
			if got.took != callLimit || !errors.Is(got.err, context.DeadlineExceeded) {
				b.Errorf("the second call ended after %v with the error %v", got.took, got.err)
			}
			for _, id := range list {
				b.is(id, exyron.StatusCompleted, 1)
			}
			b.clean()
		})
	})
}

// A store can leave something that waits for the end of the context of a call. That end comes
// when the call returns, and the next call gets another context.
func TestCallThatLeavesSomethingOnItsContext(t *testing.T) {
	with(t, waits, exyron.WorkerConfig{}, func(b *bench) {
		b.handle("work", ok)
		var mu sync.Mutex
		var contexts []context.Context
		var ended []time.Duration
		b.store.set(nil, func(ctx context.Context, c *call) error {
			if c.name != "Complete" {
				return nil
			}
			mu.Lock()
			defer mu.Unlock()
			contexts = append(contexts, ctx)
			if len(contexts) == 1 {
				context.AfterFunc(ctx, func() {
					mu.Lock()
					defer mu.Unlock()
					ended = append(ended, time.Since(b.store.began))
				})
			}
			return nil
		})
		b.start()
		b.pass(time.Second)
		list := b.add(nil, nil)
		b.pass(time.Second)

		mu.Lock()
		calls, times := slices.Clone(contexts), slices.Clone(ended)
		mu.Unlock()
		if len(times) != 1 || times[0] != time.Second {
			b.Fatalf("what waited for the end of the context was called at %v, want once after 1s", times)
		}
		if len(calls) != 2 || calls[0] == calls[1] {
			b.Fatalf("there were %d calls, or the second one got the context of the first", len(calls))
		}
		if err := calls[0].Err(); !errors.Is(err, context.Canceled) {
			b.Errorf("the context of the first call has the error %v after the call", err)
		}
		for _, id := range list {
			b.is(id, exyron.StatusCompleted, 1)
		}
		b.clean()
	})
}
