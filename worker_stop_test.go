package exyron_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	exyron "github.com/DragonUncaged/exyron-go"
)

// numbers checks a ShutdownError without its Err.
func (b *bench) numbers(err error, want exyron.ShutdownError) *exyron.ShutdownError {
	b.Helper()
	var got *exyron.ShutdownError
	if !errors.As(err, &got) {
		b.Fatalf("Run returned %v", err)
	}
	numbers := *got
	numbers.Err = nil
	if numbers != want {
		b.Errorf("Run returned %+v, not %+v", numbers, want)
	}
	return got
}

func TestStopWaitsForRunningJobs(t *testing.T) {
	with(t, waits, exyron.WorkerConfig{Queues: map[string]int{"work": 2}}, func(b *bench) {
		b.handle("work", func(ctx context.Context, _ *exyron.Job) (json.RawMessage, error) {
			time.Sleep(24 * time.Second)
			return nil, ctx.Err()
		})
		b.start()
		first := b.add(nil)[0]
		b.pass(4 * time.Second)
		list := b.add(nil, nil)
		synctest.Wait()
		took, err := b.end()
		if err != nil || took != 24*time.Second {
			b.Errorf("Run took %v and returned %v", took, err)
		}
		b.is(first, exyron.StatusCompleted, 1)
		b.is(list[0], exyron.StatusCompleted, 1)
		b.is(list[1], exyron.StatusPending, 1) // It was not claimed any more.
		if n := len(b.store.made("Confirm")); n != 1 {
			b.Errorf("%d calls confirm the jobs that still run", n)
		}
	})
}

// Jobs that a claim brings after the end of the context go back without an attempt.
func TestStopDuringAClaim(t *testing.T) {
	for name, k := range map[string]kind{"waits": waits, "polls": polls} {
		t.Run(name, func(t *testing.T) {
			with(t, k, exyron.WorkerConfig{Queues: map[string]int{"work": 2}}, func(b *bench) {
				b.handle("work", func(context.Context, *exyron.Job) (json.RawMessage, error) {
					b.Error("a job started after the end")
					return nil, nil
				})
				b.store.set(nil, func(_ context.Context, c *call) error {
					if len(c.ids) > 0 && strings.HasPrefix(c.name, "Claim") {
						time.Sleep(2 * time.Second)
					}
					return nil
				})
				list := b.add(nil, nil)
				b.start()
				if took, err := b.end(); err != nil || took != 2*time.Second {
					b.Errorf("Run took %v and returned %v", took, err)
				}
				for _, id := range list {
					b.is(id, exyron.StatusPending, 1)
				}
				b.sees()
			})
		})
	}
}

func TestHandlerAdmissionAfterJobStarted(t *testing.T) {
	for _, reason := range []string{"shutdown grace", "released", "claim lost"} {
		t.Run(reason, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				callback := make(chan struct{})
				resume := sync.OnceFunc(func() { close(callback) })
				b := newBench(t, waits, exyron.WorkerConfig{
					ShutdownTimeout: time.Second,
					OnEvent: func(e exyron.Event) {
						if _, started := e.(exyron.JobStarted); started {
							<-callback
						}
					},
				})
				defer func() { b.stop() }()
				defer resume()
				b.handle("work", func(context.Context, *exyron.Job) (json.RawMessage, error) {
					b.Error("the handler ran despite cancellation")
					return nil, nil
				})
				id := b.add(long)[0]
				b.start()
				b.sees("JobStarted")
				if reason == "claim lost" {
					b.take(id, `"theirs"`)
					b.pass(20 * time.Second)
					resume()
					b.is(id, exyron.StatusCompleted, 1)
					b.sees("JobStarted", "JobClaimLost")
					b.clean()
					return
				}
				b.stop()
				b.pass(time.Second)
				if reason == "released" {
					b.pass(time.Second)
					b.is(id, exyron.StatusPending, 2)
				}
				resume()
				_ = b.numbers(<-b.result, exyron.ShutdownError{TimedOut: 1, Returned: 1})
				b.is(id, exyron.StatusPending, 2)
				b.sees("JobStarted", "JobReturned")
			})
		})
	}
}

func TestStopCutsHandlersShort(t *testing.T) {
	for name, c := range map[string]struct {
		returns  error
		stubborn bool
		status   exyron.Status
		attempt  int
		event    string
		returned int
	}{
		"success":           {nil, false, exyron.StatusCompleted, 1, "JobCompleted", 0},
		"a permanent error": {exyron.Permanent(errors.New("no")), false, exyron.StatusDead, 1, "JobDead", 0},
		"a permanent error with panicking Unwrap": {exyron.Permanent(panicsInUnwrap{}), false, exyron.StatusDead, 1, "JobDead", 0},
		"another run":     {exyron.RetryAfter(time.Hour, nil), false, exyron.StatusPending, 2, "JobRetried", 0},
		"an error":        {errors.New("cut short"), false, exyron.StatusPending, 2, "JobReturned", 1},
		"nothing in time": {nil, true, exyron.StatusPending, 2, "JobReturned", 1},
	} {
		t.Run(name, func(t *testing.T) {
			with(t, waits, exyron.WorkerConfig{ShutdownTimeout: 10 * time.Second}, func(b *bench) {
				var cause error
				b.handle("work", func(ctx context.Context, _ *exyron.Job) (json.RawMessage, error) {
					<-ctx.Done()
					cause = context.Cause(ctx)
					if c.stubborn {
						time.Sleep(time.Hour)
					}
					return nil, c.returns
				})
				b.start()
				// It is the last run that is allowed. Being cut short does not use it up.
				id := b.add(func(job *exyron.Job) { long(job); job.MaxAttempts = 1 })[0]
				synctest.Wait()
				took, err := b.end()
				want, limit := exyron.ShutdownError{TimedOut: 1, Returned: c.returned}, 10*time.Second
				if c.stubborn {
					want.Handlers, limit = 1, limit+1500*time.Millisecond
				}
				if stopped := b.numbers(err, want); stopped.Err != nil {
					b.Errorf("the error wraps %v", stopped.Err)
				}
				if took != limit {
					b.Errorf("Run took %v", took)
				}
				synctest.Wait()
				if !errors.Is(cause, exyron.ErrShutdown) {
					b.Errorf("the cause is %v", cause)
				}
				b.is(id, c.status, c.attempt)
				b.sees("JobStarted", c.event)
				b.pass(2 * time.Hour)
				b.is(id, c.status, c.attempt) // What a handler does after the end changes nothing.
				b.sees("JobStarted", c.event)
			})
		})
	}
}

func TestStopWithoutAStore(t *testing.T) {
	for name, hangs := range map[string]bool{"it fails": false, "it hangs": true} {
		t.Run(name, func(t *testing.T) {
			with(t, waits, exyron.WorkerConfig{Queues: map[string]int{"work": 3}, ShutdownTimeout: 10 * time.Second}, func(b *bench) {
				b.handle("work", obedient)
				b.handle("quick", func(context.Context, *exyron.Job) (json.RawMessage, error) {
					time.Sleep(2 * time.Second)
					return nil, nil
				})
				b.start()
				b.add(long, long, func(job *exyron.Job) { job.Name = "quick" })
				synctest.Wait()
				b.store.set(func(ctx context.Context, c *call) error {
					if hangs {
						<-ctx.Done()
						return ctx.Err()
					}
					return errDown
				}, nil)
				took, err := b.end()
				stopped := b.numbers(err, exyron.ShutdownError{TimedOut: 2, Stranded: 3})
				if !hangs && !errors.Is(err, errDown) || stopped.Err == nil {
					b.Errorf("the error wraps %v", stopped.Err)
				}
				if took > 15*time.Second {
					b.Errorf("Run took %v", took)
				}
			})
		})
	}
}

// Nothing here ever returns: not the handler, not the store and not OnEvent.
func TestRunAlwaysReturns(t *testing.T) {
	for _, stuck := range []string{"ClaimWait", "Claim", "Complete", "CompleteAndClaim", "Release", "Confirm", "Recover", "Promote", "Paused", "OnEvent"} {
		t.Run(stuck, func(t *testing.T) {
			forever := make(chan struct{})
			k := waits
			switch stuck {
			case "Claim":
				k = polls
			case "CompleteAndClaim":
				k = chains
			}
			with(t, k, exyron.WorkerConfig{Queues: map[string]int{"work": 2}, OnEvent: func(e exyron.Event) {
				if _, ok := e.(exyron.JobCompleted); ok && stuck == "OnEvent" {
					<-forever
				}
			}}, func(b *bench) {
				forever = make(chan struct{})
				b.handle("quick", ok)
				b.handle("work", func(context.Context, *exyron.Job) (json.RawMessage, error) {
					<-forever
					return nil, nil
				})
				b.start()
				b.add(long)
				b.pass(5 * time.Second)
				b.store.set(func(_ context.Context, c *call) error {
					if c.name == stuck {
						<-forever
					}
					return nil
				}, nil)
				b.add(func(job *exyron.Job) { job.Name = "quick" })
				b.pass(40 * time.Second)
				took, err := b.end()
				var stopped *exyron.ShutdownError
				if !errors.As(err, &stopped) || stopped.Handlers != 1 || stopped.Calls != 1 {
					b.Errorf("Run returned %v", err)
				}
				if took > 30*time.Second {
					b.Errorf("Run took %v", took)
				}
				b.mu.Lock()
				events := len(b.events)
				b.mu.Unlock()
				close(forever) // The goroutines that were left end now, or the test fails.
				synctest.Wait()
				b.mu.Lock()
				defer b.mu.Unlock()
				if n := len(b.events) - events; n != 0 {
					b.Errorf("%d events after Run returned", n)
				}
			})
		})
	}
}

func TestStopWithAnEndedContext(t *testing.T) {
	with(t, waits, exyron.WorkerConfig{}, func(b *bench) {
		b.handle("work", ok)
		ctx, cancel := context.WithCancel(b.Context())
		cancel()
		id := b.add(nil)[0]
		if err := b.worker.Run(ctx); err != nil {
			b.Errorf("Run returned %v", err)
		}
		b.is(id, exyron.StatusPending, 1)
	})
}

// The store finds out that another program has raised the version of the format.
func TestAnotherFormatVersion(t *testing.T) {
	mismatch := fmt.Errorf("%w: it has 2, this program knows 1", exyron.ErrFormatMismatch)
	for _, first := range []string{"Claim", "ClaimWait", "Recover", "Promote", "Paused"} {
		t.Run(first, func(t *testing.T) {
			k := waits
			if first == "Claim" {
				k = pauses
			}
			with(t, k, exyron.WorkerConfig{Queues: map[string]int{"work": 2}}, func(b *bench) {
				b.handle("work", func(context.Context, *exyron.Job) (json.RawMessage, error) {
					time.Sleep(5 * time.Minute) // more than ShutdownTimeout
					return nil, nil
				})
				b.start()
				id := b.add(long)[0]
				b.pass(time.Second)
				started, times := eventsOf[exyron.JobStarted](b)
				if len(started) != 1 {
					b.Fatal("the job did not start")
				}
				var since time.Duration
				b.store.set(func(_ context.Context, c *call) error {
					if c.name == first {
						since = c.at
						return mismatch
					}
					return nil
				}, nil)
				err := <-b.result
				if !errors.Is(err, exyron.ErrFormatMismatch) || err.Error() != mismatch.Error() {
					b.Errorf("Run returned %v", err)
				}
				if now := time.Since(b.store.began); now != times[0]+5*time.Minute {
					b.Errorf("Run returned after %v", now)
				}
				b.is(id, exyron.StatusCompleted, 1)
				b.sees("JobStarted", "JobCompleted")
				for _, name := range []string{"Claim", "ClaimWait", "Recover", "Promote", "Paused"} {
					for _, c := range b.store.made(name) {
						if c.at > since {
							b.Errorf("%s was called at %v, after the mismatch at %v", name, c.at, since)
						}
					}
				}
				if n := len(b.store.made("Confirm")); n < 14 || n > 15 {
					b.Errorf("%d calls confirm the job that still runs", n)
				}
			})
		})
	}
}

func TestFormatMismatchDuringAClaim(t *testing.T) {
	with(t, pauses, exyron.WorkerConfig{}, func(b *bench) {
		b.handle("work", func(context.Context, *exyron.Job) (json.RawMessage, error) {
			b.Error("a job started after the mismatch")
			return nil, nil
		})
		b.store.set(func(_ context.Context, c *call) error {
			if c.name == "Paused" && c.at > 0 {
				return exyron.ErrFormatMismatch
			}
			return nil
		}, func(_ context.Context, c *call) error {
			if c.name == "Claim" && len(c.ids) > 0 {
				time.Sleep(2 * time.Second)
			}
			return nil
		})
		id := b.add(nil)[0]
		b.start()
		if err := <-b.result; !errors.Is(err, exyron.ErrFormatMismatch) {
			b.Errorf("Run returned %v", err)
		}
		b.is(id, exyron.StatusPending, 1)
	})
}

// While running jobs finish after a mismatch, the context of Run still limits them.
func TestStopAfterFormatMismatch(t *testing.T) {
	with(t, waits, exyron.WorkerConfig{ShutdownTimeout: 10 * time.Second}, func(b *bench) {
		b.handle("work", obedient)
		b.start()
		id := b.add(long)[0]
		b.store.set(func(_ context.Context, c *call) error {
			if c.name == "Promote" {
				return exyron.ErrFormatMismatch
			}
			return nil
		}, nil)
		b.pass(time.Hour)
		b.is(id, exyron.StatusActive, 1)
		took, err := b.end()
		_ = b.numbers(err, exyron.ShutdownError{TimedOut: 1, Returned: 1})
		if !errors.Is(err, exyron.ErrFormatMismatch) {
			b.Errorf("Run returned %v", err)
		}
		if took != 10*time.Second {
			b.Errorf("Run took %v", took)
		}
		b.is(id, exyron.StatusPending, 2)
	})
}

func TestClosedStoreEndsRun(t *testing.T) {
	with(t, waits, exyron.WorkerConfig{}, func(b *bench) {
		b.handle("work", ok)
		b.start()
		b.pass(time.Second / 2)
		if err := b.store.Close(); err != nil {
			b.Fatal(err)
		}
		if err := <-b.result; !errors.Is(err, exyron.ErrStoreClosed) {
			b.Errorf("Run returned %v", err)
		}
	})
}

func TestShutdownErrorText(t *testing.T) {
	err := &exyron.ShutdownError{TimedOut: 1, Returned: 2, Stranded: 3, Handlers: 4, Calls: 5, Err: errDown}
	want := "the worker did not stop cleanly: 1 jobs ran out of time, 2 returned to their queues, 3 stranded; " +
		"4 handlers and 5 calls still go on: the store is down"
	if err.Error() != want {
		t.Errorf("the text is %q", err.Error())
	}
}

// heldUp runs a test in which one job was claimed and waits: OnEvent still holds up the
// goroutine of the only slot.
func heldUp(t *testing.T, test func(b *bench, id string)) {
	for name, k := range map[string]kind{"came with a claim": waits, "came with a completion": chains} {
		t.Run(name, func(t *testing.T) {
			with(t, k, exyron.WorkerConfig{OnEvent: func(e exyron.Event) {
				if _, completed := e.(exyron.JobCompleted); completed {
					time.Sleep(90 * time.Second)
				}
			}}, func(b *bench) {
				b.handle("work", ok)
				id := b.add(nil, nil)[1]
				b.start()
				b.is(id, exyron.StatusActive, 1)
				b.sees("JobStarted", "JobCompleted")
				test(b, id)
				b.stop()
				b.pass(10 * time.Minute) // OnEvent returns.
			})
		})
	}
}

func TestJobThatWaitsForItsSlot(t *testing.T) {
	t.Run("is confirmed", func(t *testing.T) {
		heldUp(t, func(b *bench, id string) {
			b.pass(89 * time.Second)
			confirms := b.store.made("Confirm")
			if len(confirms) != 4 || confirms[0].ids[0] != id {
				b.Errorf("the calls to confirm it are %+v", confirms)
			}
			b.pass(time.Second)
			b.is(id, exyron.StatusCompleted, 1)
		})
	})
	t.Run("goes back at a stop", func(t *testing.T) {
		heldUp(t, func(b *bench, id string) {
			b.stop()
			b.is(id, exyron.StatusPending, 1)
			if released := b.store.made("Release"); len(released) != 1 || released[0].count {
				b.Errorf("it was given back with %+v", released)
			}
			_ = b.numbers(<-b.result, exyron.ShutdownError{Returned: 1, Calls: 1}) // The call is the one of OnEvent.
		})
	})
	t.Run("goes back at a pause", func(t *testing.T) {
		heldUp(t, func(b *bench, id string) {
			if _, err := b.store.Pause(b.Context(), "work"); err != nil {
				b.Fatal(err)
			}
			b.pass(time.Second)
			b.is(id, exyron.StatusPending, 1)
			b.pass(2 * time.Minute)
			b.is(id, exyron.StatusPending, 1)
			b.sees("JobStarted", "JobCompleted", "QueuePaused")
			b.clean()
		})
	})
	t.Run("does not start when the claim is lost", func(t *testing.T) {
		heldUp(t, func(b *bench, id string) {
			b.take(id, `"theirs"`)
			b.pass(2 * time.Minute)
			b.sees("JobStarted", "JobCompleted")
			b.is(b.add(nil)[0], exyron.StatusCompleted, 1)
		})
	})
}

// The job is no longer here when the stop wants to give it back.
func TestStopWithALostClaim(t *testing.T) {
	with(t, waits, exyron.WorkerConfig{ShutdownTimeout: time.Second}, func(b *bench) {
		b.handle("work", obedient)
		b.start()
		id := b.add(long)[0]
		b.take(id, `"theirs"`)
		_, err := b.end()
		_ = b.numbers(err, exyron.ShutdownError{TimedOut: 1})
		b.sees("JobStarted", "JobClaimLost")
	})
}

func TestClosedStoreStrandsJobs(t *testing.T) {
	with(t, waits, exyron.WorkerConfig{}, func(b *bench) {
		b.handle("work", func(context.Context, *exyron.Job) (json.RawMessage, error) {
			time.Sleep(time.Second / 2)
			return nil, nil
		})
		b.start()
		b.add(nil)
		synctest.Wait()
		if err := b.store.Close(); err != nil {
			b.Fatal(err)
		}
		err := <-b.result
		if _ = b.numbers(err, exyron.ShutdownError{Stranded: 1}); !errors.Is(err, exyron.ErrStoreClosed) {
			b.Errorf("Run returned %v", err)
		}
		b.sees("JobStarted", "OutcomeNotStored")
	})
}
