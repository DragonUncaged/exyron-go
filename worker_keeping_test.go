package exyron_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	exyron "github.com/DragonUncaged/exyron-go"
)

// long gives a job more time than any test takes.
func long(job *exyron.Job) { job.Timeout = 24 * time.Hour }

func TestConfirmsAllHeldJobs(t *testing.T) {
	for name, k := range map[string]kind{"waits": waits, "polls": polls} {
		t.Run(name, func(t *testing.T) {
			with(t, k, exyron.WorkerConfig{Queues: map[string]int{"work": 2, "other": 2}}, func(b *bench) {
				b.handle("work", obedient)
				b.start()
				list := b.add(long, long, func(job *exyron.Job) { long(job); job.Queue = "other" })
				b.pass(10 * time.Minute)
				confirms := b.store.made("Confirm")
				if len(confirms) != 30 {
					b.Errorf("%d calls in 10 minutes", len(confirms))
				}
				for i, c := range confirms {
					if slices.Sort(c.ids); !slices.Equal(c.ids, slices.Sorted(slices.Values(list))) || c.at != time.Duration(i+1)*20*time.Second {
						b.Fatalf("call %d at %v confirms %d jobs", i, c.at, len(c.ids))
					}
				}
				for _, id := range list {
					b.is(id, exyron.StatusActive, 1)
				}
				b.sees("JobStarted", "JobStarted", "JobStarted")
				if _, err := b.end(); err == nil {
					b.Error("Run returned nil with handlers that needed to be cut short")
				}
			})
		})
	}
}

// A claim that hangs and a handler that blocks hold up neither confirming, nor recovering, nor
// promoting. Neither does one of these the others.
func TestKeepingGoesOn(t *testing.T) {
	for _, hangs := range []string{"Claim", "Complete", "Confirm", "Recover", "Promote", "Paused"} {
		t.Run(hangs, func(t *testing.T) {
			with(t, pauses, exyron.WorkerConfig{Queues: map[string]int{"work": 2}}, func(b *bench) {
				b.handle("work", func(ctx context.Context, job *exyron.Job) (json.RawMessage, error) {
					if job.Timeout == 0 {
						return nil, nil
					}
					return obedient(ctx, job)
				})
				b.start()
				b.add(long)
				b.pass(time.Second)
				b.store.set(func(ctx context.Context, c *call) error {
					if c.name == hangs {
						<-ctx.Done()
						return ctx.Err()
					}
					return nil
				}, nil)
				b.add(func(job *exyron.Job) { job.Timeout = 0 })
				before := map[string]int{}
				for name := range map[string]int{"Confirm": 0, "Recover": 0, "Promote": 0, "Paused": 0} {
					before[name] = len(b.store.made(name))
				}
				b.pass(5 * time.Minute)
				for name, want := range map[string]int{"Confirm": 15, "Recover": 10, "Promote": 300, "Paused": 300} {
					if got := len(b.store.made(name)) - before[name]; name != hangs && got != want {
						b.Errorf("%d calls of %s in 5 minutes", got, name)
					}
				}
				b.store.set(nil, nil)
				_, _ = b.end()
			})
		})
	}
}

func TestRecoversJobsOfOthers(t *testing.T) {
	with(t, waits, exyron.WorkerConfig{}, func(b *bench) {
		b.handle("work", ok)
		id := b.add(nil)[0]
		if _, err := b.store.Store.Claim(b.Context(), "work", 1); err != nil { // by a program that is gone
			b.Fatal(err)
		}
		b.pass(time.Second)
		b.start()
		b.pass(59*time.Second - 1)
		b.is(id, exyron.StatusActive, 1)
		b.pass(time.Second + 1)
		b.is(id, exyron.StatusCompleted, 1)
		if events, _ := eventsOf[exyron.JobsRecovered](b); len(events) != 1 || events[0].Queue != "work" || !slices.Equal(events[0].IDs, []string{id}) {
			b.Errorf("the events are %+v", events)
		}
		b.pass(5 * time.Minute)
		if n := len(b.store.made("Recover")); n != 13 {
			b.Errorf("%d calls in 6 minutes", n)
		}
		b.clean()
	})
}

// A pause only stops claims, so the jobs of a program that is gone come back all the same.
func TestRecoversJobsOfAPausedQueue(t *testing.T) {
	with(t, waits, exyron.WorkerConfig{}, func(b *bench) {
		b.handle("work", ok)
		id := b.add(nil)[0]
		if _, err := b.store.Store.Claim(b.Context(), "work", 1); err != nil { // by a program that is gone
			b.Fatal(err)
		}
		if _, err := b.store.Pause(b.Context(), "work"); err != nil {
			b.Fatal(err)
		}
		b.start()
		b.pass(2 * time.Minute)
		b.is(id, exyron.StatusPending, 1)
		if _, err := b.store.Resume(b.Context(), "work"); err != nil {
			b.Fatal(err)
		}
		b.pass(2 * time.Second)
		b.is(id, exyron.StatusCompleted, 1)
		b.clean()
	})
}

func TestDueJobsStartInTime(t *testing.T) {
	for name, k := range map[string]kind{"waits": waits, "polls": polls} {
		t.Run(name, func(t *testing.T) {
			started := map[string]time.Time{}
			with(t, k, exyron.WorkerConfig{}, func(b *bench) {
				b.handle("work", func(_ context.Context, job *exyron.Job) (json.RawMessage, error) {
					started[job.ID] = time.Now()
					return nil, nil
				})
				b.start()
				for _, after := range []time.Duration{time.Millisecond, 700 * time.Millisecond, 5 * time.Second, time.Hour + 123*time.Millisecond} {
					due := time.Now().Add(after)
					id := b.add(func(job *exyron.Job) { job.RunAt = due })[0]
					b.pass(after + 1010*time.Millisecond)
					if late := started[id].Sub(due); started[id].IsZero() || late < 0 || late > 1010*time.Millisecond {
						b.Errorf("the job that is due after %v starts %v late", after, late)
					}
				}
				// Once the worker knows of a job, it does not wait for the next full second.
				due := time.Now().Add(90*time.Second + 77*time.Millisecond)
				id := b.add(func(job *exyron.Job) { job.RunAt = due })[0]
				b.pass(2 * time.Minute)
				if late := started[id].Sub(due); late != 0 {
					b.Errorf("a job that the worker knew of starts %v late", late)
				}
				b.clean()
			})
		})
	}
}

func TestManyDueJobs(t *testing.T) {
	with(t, waits, exyron.WorkerConfig{Queues: map[string]int{"work": 100}}, func(b *bench) {
		b.handle("work", ok)
		b.store.promoteNext = func(promoted int, next time.Time) time.Time {
			if promoted > 0 && !next.IsZero() {
				return next.Add(time.Second)
			}
			return next
		}
		due := time.Now().Add(time.Minute)
		for range 10_000 {
			b.add(func(job *exyron.Job) { job.RunAt = due })
		}
		b.start()
		b.pass(time.Minute)
		if done, _ := eventsOf[exyron.JobCompleted](b); len(done) != 10_000 {
			b.Errorf("%d of 10000 jobs ran when they were due", len(done))
		}
		b.clean()
	})
}

// A store without work gets few calls.
func TestIdleStoreIsLeftAlone(t *testing.T) {
	for name, c := range map[string]struct {
		kind kind
		most map[string]int // calls in 10 minutes
	}{
		"waits": {waits, map[string]int{"Promote": 600, "Recover": 20, "Confirm": 0, "Paused": 600, "ClaimWait": 60, "Claim": 0}},
		"polls": {polls, map[string]int{"Promote": 600, "Recover": 20, "Confirm": 0, "Paused": 0, "ClaimWait": 0, "Claim": 600}},
	} {
		t.Run(name, func(t *testing.T) {
			with(t, c.kind, exyron.WorkerConfig{}, func(b *bench) {
				b.handle("work", ok)
				b.start()
				b.add(func(job *exyron.Job) { job.RunAt = time.Now().Add(time.Hour) })
				b.pass(10*time.Minute - 1)
				for name, most := range c.most {
					// A few more are for the start, when the pauses are still short.
					if n := len(b.store.made(name)); n > most+5 || n < most-1 {
						b.Errorf("%d calls of %s in 10 minutes", n, name)
					}
				}
				b.clean()
			})
		})
	}
}

// The clock of a store can be behind, so that it does not move a job that looks due from here.
func TestPromoteThatMovesNothing(t *testing.T) {
	with(t, waits, exyron.WorkerConfig{}, func(b *bench) {
		b.handle("work", ok)
		b.start()
		b.store.behind.Store(true)
		b.pass(time.Minute)
		if n := len(b.store.made("Promote")); n > 62 {
			b.Errorf("%d calls in a minute", n)
		}
		b.clean()
	})
}

func TestFailedCallsAreRepeated(t *testing.T) {
	for _, c := range []struct {
		kind kind
		name string
	}{{polls, "Claim"}, {waits, "ClaimWait"}, {waits, "Promote"}, {waits, "Recover"}, {waits, "Paused"}, {waits, "Confirm"}} {
		t.Run(c.name, func(t *testing.T) {
			with(t, c.kind, exyron.WorkerConfig{Queues: map[string]int{"work": 2}}, func(b *bench) {
				b.handle("work", ok)
				b.handle("long", obedient)
				b.start()
				b.add(func(job *exyron.Job) { long(job); job.Name = "long" })
				b.store.set(failing(c.name), nil)
				b.pass(time.Minute)
				failed, times := eventsOf[exyron.StoreFailed](b)
				if len(failed) < 10 || len(failed) > 20 {
					b.Fatalf("%d failures are reported in a minute", len(failed))
				}
				for i := 2; i < len(times); i++ {
					if gap, before := times[i]-times[i-1], times[i-1]-times[i-2]; gap < before || gap > 5*time.Second {
						b.Errorf("a pause of %v after one of %v", gap, before)
					}
				}
				queue := "work"
				if c.name == "Promote" || c.name == "Confirm" {
					queue = ""
				}
				if want := (exyron.StoreFailed{Call: c.name, Queue: queue, Err: errDown}); failed[0] != want {
					b.Errorf("the report is %+v", failed[0])
				}
				b.store.set(nil, nil)
				b.pass(5 * time.Second)
				id := b.add(nil)[0]
				b.pass(time.Second)
				b.is(id, exyron.StatusCompleted, 1)
				_, _ = b.end()
			})
		})
	}
}

func TestOutcomeIsStoredAfterAnOutage(t *testing.T) {
	for name, c := range map[string]struct {
		err    error
		status exyron.Status
		want   string
	}{
		"Complete": {nil, exyron.StatusCompleted, "JobCompleted"},
		"Fail":     {exyron.Permanent(errors.New("no")), exyron.StatusDead, "JobDead"},
	} {
		t.Run(name, func(t *testing.T) {
			with(t, waits, exyron.WorkerConfig{}, func(b *bench) {
				b.handle("work", func(context.Context, *exyron.Job) (json.RawMessage, error) { return nil, c.err })
				b.start()
				b.store.set(failing("Complete", "Fail", "Confirm", "Recover"), nil)
				id := b.add(nil)[0]
				b.pass(50 * time.Second)
				b.is(id, exyron.StatusActive, 1)
				b.sees("JobStarted")
				b.store.set(nil, nil)
				b.pass(5 * time.Second)
				b.is(id, c.status, 1)
				b.sees("JobStarted", c.want)
				b.clean()
			})
		})
	}
}

func TestOutcomeIsGivenUp(t *testing.T) {
	with(t, waits, exyron.WorkerConfig{}, func(b *bench) {
		runs := 0
		b.handle("work", func(context.Context, *exyron.Job) (json.RawMessage, error) { runs++; return nil, nil })
		b.start()
		b.store.set(failing("Complete"), nil)
		id := b.add(nil)[0]
		b.pass(55 * time.Second)
		b.sees("JobStarted")
		b.pass(5 * time.Second)
		b.sees("JobStarted", "OutcomeNotStored")
		if events, _ := eventsOf[exyron.OutcomeNotStored](b); events[0].ID != id || !errors.Is(events[0].Err, errDown) {
			b.Errorf("the event is %+v", events[0])
		}
		// Nobody confirms it any more, so it runs again.
		b.store.set(nil, nil)
		b.pass(90 * time.Second)
		b.is(id, exyron.StatusCompleted, 1)
		if runs != 2 {
			b.Errorf("the job ran %d times", runs)
		}
		b.clean()
	})
}

// The store takes the outcome, but the answer is lost. The second try is refused then, which is
// no lost claim.
func TestLostAnswer(t *testing.T) {
	for name, c := range map[string]struct {
		err   error
		loses string
		reads int // how many reads fail
		want  string
	}{
		"Complete":                  {nil, "Complete", 0, "JobCompleted"},
		"Complete, and a read":      {nil, "Complete", 2, "JobCompleted"},
		"Fail, for the last time":   {exyron.Permanent(errors.New("no")), "Fail", 0, "JobDead"},
		"Fail, for another attempt": {exyron.RetryAfter(time.Minute, nil), "Fail", 0, "JobRetried"},
	} {
		t.Run(name, func(t *testing.T) {
			with(t, waits, exyron.WorkerConfig{}, func(b *bench) {
				b.handle("work", func(context.Context, *exyron.Job) (json.RawMessage, error) { return nil, c.err })
				b.start()
				lost, reads := false, 0
				b.store.set(func(_ context.Context, made *call) error {
					if made.name == "Job" && reads < c.reads {
						reads++
						return errDown
					}
					return nil
				}, func(_ context.Context, made *call) error {
					if made.name == c.loses && !lost {
						lost = true
						return errDown
					}
					return nil
				})
				b.add(nil)
				b.pass(10 * time.Second)
				b.sees("JobStarted", c.want)
				failed, _ := eventsOf[exyron.StoreFailed](b)
				if len(failed) != 1+c.reads {
					b.Errorf("the failure events are %+v", failed)
				}
				for i, event := range failed {
					if i > 0 && (event.Call != c.loses || !errors.Is(event.Err, errDown) || !strings.Contains(event.Err.Error(), "Job")) {
						b.Errorf("the reconciliation failure is %+v", event)
					}
				}
				b.clean()
			})
		})
	}
}

// Another worker takes over a job while this one cannot reach the store.
func TestLostClaim(t *testing.T) {
	for name, stubborn := range map[string]bool{"a handler that stops": false, "a handler that goes on": true} {
		t.Run(name, func(t *testing.T) {
			with(t, waits, exyron.WorkerConfig{}, func(b *bench) {
				var cause error
				b.handle("work", func(ctx context.Context, _ *exyron.Job) (json.RawMessage, error) {
					<-ctx.Done()
					cause = context.Cause(ctx)
					if stubborn {
						time.Sleep(time.Minute)
					}
					return json.RawMessage(`"mine"`), nil
				})
				b.handle("quick", ok)
				b.start()
				id := b.add(long)[0]
				b.take(id, `"theirs"`)
				b.pass(20 * time.Second)
				b.sees("JobStarted", "JobClaimLost")
				if !errors.Is(cause, exyron.ErrClaimLost) {
					b.Errorf("the cause is %v", cause)
				}
				b.pass(2 * time.Minute)
				if job := b.job(id); string(job.Result) != `"theirs"` {
					b.Errorf("the result is %s", job.Result)
				}
				if n := len(b.store.made("Complete")) + len(b.store.made("Fail")); n != 0 {
					b.Errorf("%d tries to store the outcome of a job that was lost", n)
				}
				b.is(b.add(func(job *exyron.Job) { job.Name = "quick" })[0], exyron.StatusCompleted, 1)
				b.clean()
			})
		})
	}
}

// take gives an active job to somebody else, who completes it.
func (b *bench) take(id, result string) {
	b.Helper()
	synctest.Wait()
	store := b.store.Store
	if _, err := store.Pause(b.Context(), "work"); err != nil {
		b.Fatal(err)
	}
	if _, err := store.Recover(b.Context(), "work", 0); err != nil {
		b.Fatal(err)
	}
	if _, err := store.Resume(b.Context(), "work"); err != nil {
		b.Fatal(err)
	}
	claims, err := store.Claim(b.Context(), "work", 1)
	if err != nil || len(claims) != 1 || claims[0].Job.ID != id {
		b.Fatalf("the job cannot be taken: %v, %v", claims, err)
	}
	if err := store.Complete(b.Context(), claims[0], json.RawMessage(result)); err != nil {
		b.Fatal(err)
	}
}

// The outcome comes too late, and the store refuses it.
func TestRefusedOutcome(t *testing.T) {
	with(t, waits, exyron.WorkerConfig{}, func(b *bench) {
		b.handle("work", func(context.Context, *exyron.Job) (json.RawMessage, error) {
			time.Sleep(time.Second)
			return json.RawMessage(`"mine"`), nil
		})
		b.start()
		id := b.add(nil)[0]
		b.take(id, `"theirs"`)
		b.pass(time.Second)
		b.sees("JobStarted", "JobClaimLost")
		if failed, _ := eventsOf[exyron.StoreFailed](b); len(failed) != 0 {
			b.Errorf("the refusal is reported as a failure: %+v", failed)
		}
		b.clean()
	})
}

// A worker can get a job a second time while its first handler still runs. The first claim is
// lost then, and the second one is not.
func TestSameJobTwice(t *testing.T) {
	with(t, waits, exyron.WorkerConfig{Queues: map[string]int{"work": 2}}, func(b *bench) {
		var causes []error
		b.handle("work", func(ctx context.Context, job *exyron.Job) (json.RawMessage, error) {
			select {
			case <-ctx.Done():
				causes = append(causes, context.Cause(ctx))
				return nil, ctx.Err()
			case <-time.After(time.Minute):
				return json.RawMessage(`"second"`), nil
			}
		})
		b.start()
		id := b.add(long)[0]
		b.pass(10 * time.Second)
		if _, err := b.store.Store.Recover(b.Context(), "work", 0); err != nil {
			b.Fatal(err)
		}
		b.pass(time.Minute)
		lost, _ := eventsOf[exyron.JobClaimLost](b)
		started, _ := eventsOf[exyron.JobStarted](b)
		completed, _ := eventsOf[exyron.JobCompleted](b)
		if len(lost) != 1 || len(started) != 2 || len(completed) != 1 {
			b.Errorf("%d claims were lost, %d jobs started and %d completed", len(lost), len(started), len(completed))
		}
		if len(causes) != 1 || !errors.Is(causes[0], exyron.ErrClaimLost) {
			b.Errorf("the causes are %v", causes)
		}
		b.is(id, exyron.StatusCompleted, 1)
		b.clean()
	})
}

func TestPause(t *testing.T) {
	for name, k := range map[string]kind{"waits": waits, "pauses": pauses} {
		t.Run(name, func(t *testing.T) {
			with(t, k, exyron.WorkerConfig{Queues: map[string]int{"work": 2, "other": 1}}, func(b *bench) {
				b.handle("work", func(ctx context.Context, _ *exyron.Job) (json.RawMessage, error) {
					select {
					case <-ctx.Done():
						b.Error("a pause ended the context of a running job")
					case <-time.After(10 * time.Second):
					}
					return nil, nil
				})
				b.start()
				running := b.add(nil)[0]
				b.pass(2500 * time.Millisecond)
				if _, err := b.store.Pause(b.Context(), "work"); err != nil {
					b.Fatal(err)
				}
				b.pass(time.Second)
				b.sees("JobStarted", "QueuePaused")
				claims := func() (n int) {
					for _, c := range append(b.store.made("Claim"), b.store.made("ClaimWait")...) {
						if c.queue == "work" {
							n++
						}
					}
					return n
				}
				before := claims()
				waiting := b.add(nil)[0]
				other := b.add(func(job *exyron.Job) { job.Queue = "other" })[0]
				b.pass(time.Minute)
				b.is(running, exyron.StatusCompleted, 1)
				b.is(waiting, exyron.StatusPending, 1)
				b.is(other, exyron.StatusCompleted, 1)
				if n := claims() - before; n != 0 {
					b.Errorf("%d claims from a paused queue", n)
				}
				b.sees("JobStarted", "QueuePaused", "JobStarted", "JobCompleted", "JobCompleted")
				if _, err := b.store.Resume(b.Context(), "work"); err != nil {
					b.Fatal(err)
				}
				b.pass(time.Second)
				b.is(waiting, exyron.StatusActive, 1)
				// The worker looks for jobs while it tells about the end of the pause, so either event can
				// be the first.
				resumed, _ := eventsOf[exyron.QueueResumed](b)
				started, _ := eventsOf[exyron.JobStarted](b)
				completed, _ := eventsOf[exyron.JobCompleted](b)
				if len(resumed) != 1 || len(started) != 3 || len(completed) != 2 {
					b.Errorf("%d pauses ended, %d jobs started and %d completed", len(resumed), len(started), len(completed))
				}
				b.pass(10 * time.Second)
				b.clean()
			})
		})
	}
}

// A claim is on its way while the queue is paused, and brings its jobs afterwards.
func TestPauseDuringAClaim(t *testing.T) {
	with(t, pauses, exyron.WorkerConfig{Queues: map[string]int{"work": 2}}, func(b *bench) {
		b.handle("work", func(context.Context, *exyron.Job) (json.RawMessage, error) {
			b.Error("a job started after its queue was paused")
			return nil, nil
		})
		b.store.set(nil, func(_ context.Context, c *call) error {
			if len(c.ids) > 0 && c.name == "Claim" {
				time.Sleep(3 * time.Second)
			}
			return nil
		})
		list := b.add(nil, nil)
		b.start()
		if _, err := b.store.Pause(b.Context(), "work"); err != nil {
			b.Fatal(err)
		}
		b.pass(time.Minute)
		for _, id := range list {
			b.is(id, exyron.StatusPending, 1)
		}
		if released := b.store.made("Release"); len(released) != 1 || released[0].count || released[0].at != 3*time.Second {
			b.Errorf("the jobs were given back with %+v", released)
		}
		b.sees("QueuePaused")
		b.clean()
	})
}

func ExampleQueueBlocked() {
	watch := func(event exyron.Event) {
		if blocked, ok := event.(exyron.QueueBlocked); ok {
			fmt.Printf("%d handlers for %q ignore their context\n", blocked.Handlers, blocked.Queue)
		}
	}
	watch(exyron.QueueBlocked{Queue: "mail", Handlers: 4})
	// Output: 4 handlers for "mail" ignore their context
}

// A store must wait in ClaimWait. One that does not is not asked all the time.
func TestStoreThatDoesNotWait(t *testing.T) {
	with(t, waits, exyron.WorkerConfig{}, func(b *bench) {
		b.handle("work", ok)
		b.store.idle.Store(true)
		b.start()
		b.pass(time.Minute)
		if n := len(b.store.made("ClaimWait")); n > 62 {
			b.Errorf("%d calls in a minute", n)
		}
		b.store.idle.Store(false)
		b.pass(time.Second)
		b.is(b.add(nil)[0], exyron.StatusCompleted, 1)
		b.clean()
	})
}
