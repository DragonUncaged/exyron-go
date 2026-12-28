package exyron_test

import (
	"context"
	"encoding/json"
	"errors"
	"runtime"
	"testing"
	"testing/synctest"
	"time"

	exyron "github.com/DragonUncaged/exyron-go"
)

// These tests are about a store that is an exyron.CompleteClaimer. The other tests of the worker
// mostly have one that is not, and a few run with both.

// brought returns how many jobs came with the calls of a method.
func (b *bench) brought(name string) (n int) {
	for _, c := range b.store.made(name) {
		n += len(c.ids)
	}
	return n
}

func TestNextJobComesWithTheCompletion(t *testing.T) {
	with(t, chains, exyron.WorkerConfig{}, func(b *bench) {
		b.handle("work", ok)
		list := b.add(nil, nil, nil, nil, nil)
		b.start()
		for _, id := range list {
			b.is(id, exyron.StatusCompleted, 1)
		}
		if n := b.brought("ClaimWait"); n != 1 {
			b.Errorf("%d jobs came with a claim of their own, not only the first one", n)
		}
		if n, single := len(b.store.made("CompleteAndClaim")), len(b.store.made("Complete")); n != 5 || single != 0 {
			b.Errorf("%d calls complete a job and claim the next one, and %d only complete", n, single)
		}
		b.sees("JobStarted", "JobCompleted", "JobStarted", "JobCompleted", "JobStarted", "JobCompleted",
			"JobStarted", "JobCompleted", "JobStarted", "JobCompleted")
		b.is(b.add(nil)[0], exyron.StatusCompleted, 1) // The slot is free again.
		b.clean()
	})
}

// A job that fails is not completed, so the next one needs a claim of its own.
func TestFailedJobBringsNoNextOne(t *testing.T) {
	with(t, chains, exyron.WorkerConfig{}, func(b *bench) {
		b.handle("work", func(_ context.Context, job *exyron.Job) (json.RawMessage, error) {
			switch job.Attempt {
			case 1:
				return nil, exyron.RetryAfter(0, nil)
			case 2:
				return json.RawMessage("{"), nil // It cannot be stored.
			}
			return nil, nil
		})
		list := b.add(nil, nil)
		b.start()
		b.pass(time.Minute)
		for _, id := range list {
			b.is(id, exyron.StatusCompleted, 3)
		}
		if n := len(b.store.made("Fail")); n != 4 {
			b.Errorf("%d calls of Fail", n)
		}
		b.clean()
	})
}

// The answer with the next job comes after the stop has begun.
func TestStopWhileTheNextJobComes(t *testing.T) {
	with(t, chains, exyron.WorkerConfig{}, func(b *bench) {
		b.handle("work", ok)
		b.store.set(nil, func(_ context.Context, c *call) error {
			if c.name == "CompleteAndClaim" {
				time.Sleep(2 * time.Second)
			}
			return nil
		})
		list := b.add(nil, nil)
		b.start()
		if took, err := b.end(); err != nil || took != 2*time.Second {
			b.Errorf("Run took %v and returned %v", took, err)
		}
		b.is(list[0], exyron.StatusCompleted, 1)
		b.is(list[1], exyron.StatusPending, 1)
		b.sees("JobStarted", "JobCompleted")
		if released := b.store.made("Release"); len(released) != 1 || released[0].count {
			b.Errorf("the next job was given back with %+v", released)
		}
	})
}

// The answer comes only when the stop ends all calls, so the next job cannot be given back.
func TestNextJobComesWithTheLastAnswer(t *testing.T) {
	with(t, chains, exyron.WorkerConfig{ShutdownTimeout: time.Second}, func(b *bench) {
		b.handle("work", ok)
		b.store.set(nil, func(ctx context.Context, c *call) error {
			if c.name == "CompleteAndClaim" {
				<-ctx.Done()
			}
			return nil
		})
		list := b.add(nil, nil)
		b.start()
		_, err := b.end()
		if _ = b.numbers(err, exyron.ShutdownError{Stranded: 1}); !errors.Is(err, context.Canceled) {
			b.Errorf("Run returned %v", err)
		}
		b.is(list[0], exyron.StatusCompleted, 1)
		b.is(list[1], exyron.StatusActive, 1) // Another worker recovers it.
	})
}

// A stopping worker completes its jobs and asks for no more.
func TestStopClaimsNoNextJob(t *testing.T) {
	with(t, chains, exyron.WorkerConfig{}, func(b *bench) {
		b.handle("work", func(context.Context, *exyron.Job) (json.RawMessage, error) {
			time.Sleep(5 * time.Second)
			return nil, nil
		})
		list := b.add(nil, nil)
		b.start()
		if took, err := b.end(); err != nil || took != 5*time.Second {
			b.Errorf("Run took %v and returned %v", took, err)
		}
		b.is(list[0], exyron.StatusCompleted, 1)
		b.is(list[1], exyron.StatusPending, 1)
		if n := len(b.store.made("CompleteAndClaim")) + len(b.store.made("Release")); n != 0 {
			b.Errorf("%d calls claim a job or give one back", n)
		}
	})
}

// After a mismatch of the format, jobs can still be completed, and none may be claimed.
func TestMismatchClaimsNoNextJob(t *testing.T) {
	with(t, chains, exyron.WorkerConfig{}, func(b *bench) {
		b.handle("work", func(context.Context, *exyron.Job) (json.RawMessage, error) {
			time.Sleep(10 * time.Second)
			return nil, nil
		})
		list := b.add(nil, nil)
		b.start()
		b.store.set(func(_ context.Context, c *call) error {
			if c.name == "Promote" {
				return exyron.ErrFormatMismatch
			}
			return nil
		}, nil)
		if err := <-b.result; !errors.Is(err, exyron.ErrFormatMismatch) {
			b.Errorf("Run returned %v", err)
		}
		b.is(list[0], exyron.StatusCompleted, 1)
		b.is(list[1], exyron.StatusPending, 1)
		if n := len(b.store.made("CompleteAndClaim")); n != 0 {
			b.Errorf("%d calls claim a job", n)
		}
	})
}

func TestPauseAndTheNextJob(t *testing.T) {
	for name, c := range map[string]struct {
		handler, answer time.Duration // how long they take
		together        int           // calls of CompleteAndClaim before the pause ends
	}{
		"paused before the job is completed": {5 * time.Second, 0, 0},
		"paused while the next job comes":    {0, 5 * time.Second, 1},
	} {
		t.Run(name, func(t *testing.T) {
			with(t, chains, exyron.WorkerConfig{}, func(b *bench) {
				b.handle("work", func(context.Context, *exyron.Job) (json.RawMessage, error) {
					time.Sleep(c.handler)
					return nil, nil
				})
				b.store.set(nil, func(_ context.Context, made *call) error {
					if made.name == "CompleteAndClaim" {
						time.Sleep(c.answer)
					}
					return nil
				})
				list := b.add(nil, nil)
				b.start()
				b.pass(100 * time.Millisecond)
				if _, err := b.store.Pause(b.Context(), "work"); err != nil {
					b.Fatal(err)
				}
				b.pass(time.Minute)
				b.is(list[0], exyron.StatusCompleted, 1)
				b.is(list[1], exyron.StatusPending, 1)
				b.sees("JobStarted", "QueuePaused", "JobCompleted")
				if n := len(b.store.made("CompleteAndClaim")); n != c.together {
					b.Errorf("%d calls complete a job and claim the next one", n)
				}
				b.store.set(nil, nil)
				if _, err := b.store.Resume(b.Context(), "work"); err != nil {
					b.Fatal(err)
				}
				b.pass(10 * time.Second)
				b.is(list[1], exyron.StatusCompleted, 1)
				b.clean()
			})
		})
	}
}

// Handlers that ignore their context fill the slots, before a job is completed or while the next
// one comes with that.
func TestBlockedQueueAndTheNextJob(t *testing.T) {
	for name, c := range map[string]struct {
		handler, answer time.Duration
		together        int
	}{
		"blocked before the job is completed": {2 * time.Second, 0, 0},
		"blocked while the next job comes":    {500 * time.Millisecond, time.Second, 1},
	} {
		t.Run(name, func(t *testing.T) {
			with(t, chains, exyron.WorkerConfig{Queues: map[string]int{"work": 2}}, func(b *bench) {
				release := make(chan struct{})
				b.handle("work", func(context.Context, *exyron.Job) (json.RawMessage, error) {
					<-release
					return nil, nil
				})
				b.handle("slow", func(context.Context, *exyron.Job) (json.RawMessage, error) {
					time.Sleep(c.handler)
					return nil, nil
				})
				b.handle("quick", ok)
				b.store.set(nil, func(_ context.Context, made *call) error {
					if made.name == "CompleteAndClaim" {
						time.Sleep(c.answer)
					}
					return nil
				})
				stuck := func(job *exyron.Job) { job.Timeout, job.MaxAttempts = time.Second, 1 }
				named := func(name string) func(*exyron.Job) { return func(job *exyron.Job) { job.Name = name } }
				b.start()
				b.add(stuck)
				b.pass(time.Second)
				list := b.add(stuck, named("slow"), named("quick"))
				b.pass(10 * time.Second)
				b.is(list[1], exyron.StatusCompleted, 1)
				b.is(list[2], exyron.StatusPending, 1)
				if n := len(b.store.made("CompleteAndClaim")); n != c.together {
					b.Errorf("%d calls complete a job and claim the next one", n)
				}
				b.store.set(nil, nil)
				close(release)
				b.pass(time.Second)
				b.is(list[2], exyron.StatusCompleted, 1)
				b.clean()
			})
		})
	}
}

// sameAgain is a store that hands out a job once more in the call that completes it.
type sameAgain struct {
	chaining
	runs      int
	confirmed []string // while the second run goes on
}

func (s *sameAgain) CompleteAndClaim(ctx context.Context, claim exyron.Claim, result json.RawMessage, _ string) (*exyron.Claim, error) {
	if s.runs++; s.runs > 1 {
		return nil, nil
	}
	if err := s.Complete(ctx, claim, result); err != nil {
		return nil, err
	}
	job, err := s.Job(ctx, claim.Job.ID)
	if err != nil {
		return nil, err
	}
	return &exyron.Claim{Job: job, Token: "again"}, nil
}

func (s *sameAgain) Confirm(_ context.Context, claims []exyron.Claim) ([]string, error) {
	for _, claim := range claims {
		s.confirmed = append(s.confirmed, claim.Token)
	}
	return nil, nil
}

// The next job has the id of the one that has just ended. Neither spoils the other.
func TestSameJobComesNext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newBench(t, chains, exyron.WorkerConfig{})
		store := &sameAgain{chaining: chaining{waiting{pausing{b.store, b.store}}}}
		started, completed, lost := 0, 0, 0
		worker, err := exyron.NewWorker(store, exyron.WorkerConfig{
			Queues: map[string]int{"work": 1},
			OnEvent: func(e exyron.Event) {
				switch e.(type) {
				case exyron.JobStarted:
					started++
				case exyron.JobCompleted:
					completed++
				case exyron.JobClaimLost:
					lost++
				}
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		b.worker = worker
		b.handle("work", func(ctx context.Context, _ *exyron.Job) (json.RawMessage, error) {
			if store.runs == 1 {
				time.Sleep(25 * time.Second)
			}
			return nil, ctx.Err()
		})
		b.add(nil)
		b.start()
		b.pass(time.Minute)
		if started != 2 || completed != 2 || lost != 0 {
			t.Errorf("%d runs started, %d were completed and %d lost", started, completed, lost)
		}
		if len(store.confirmed) != 1 || store.confirmed[0] != "again" {
			t.Errorf("the claims %q were confirmed", store.confirmed)
		}
		b.clean()
	})
}

// OnEvent ends the goroutine that has just got the next job.
func TestNextJobSurvivesOnEvent(t *testing.T) {
	for name, abuse := range map[string]func(){
		"panic":  func() { panic("oh no") },
		"Goexit": runtime.Goexit,
	} {
		t.Run(name, func(t *testing.T) {
			with(t, chains, exyron.WorkerConfig{OnEvent: func(e exyron.Event) {
				if _, completed := e.(exyron.JobCompleted); completed {
					abuse()
				}
			}}, func(b *bench) {
				b.handle("work", ok)
				list := b.add(nil, nil, nil)
				b.start()
				for _, id := range list {
					b.is(id, exyron.StatusCompleted, 1)
				}
				if n := b.brought("ClaimWait"); n != 1 {
					b.Errorf("%d jobs came with a claim of their own", n)
				}
				b.clean()
			})
		})
	}
}

// The store completes the job and claims the next one, but the answer is lost. The worker finds out
// about the first, and the second is recovered.
func TestLostAnswerWithTheNextJob(t *testing.T) {
	with(t, chains, exyron.WorkerConfig{}, func(b *bench) {
		b.handle("work", ok)
		lost := false
		b.store.set(nil, func(_ context.Context, c *call) error {
			if c.name == "CompleteAndClaim" && !lost {
				lost = true
				return errDown
			}
			return nil
		})
		list := b.add(nil, nil)
		b.start()
		b.pass(10 * time.Second)
		b.sees("JobStarted", "JobCompleted")
		b.is(list[1], exyron.StatusActive, 1)
		if failed, _ := eventsOf[exyron.StoreFailed](b); len(failed) != 1 || failed[0].Call != "Complete" {
			b.Errorf("the failure events are %+v", failed)
		}
		if n, single := len(b.store.made("CompleteAndClaim")), len(b.store.made("Complete")); n != 1 || single != 1 {
			b.Errorf("%d tries claim the next job too, and %d do not", n, single)
		}
		b.pass(2 * time.Minute)
		b.is(list[1], exyron.StatusCompleted, 1)
		b.clean()
	})
}

// Each queue goes on, and so does a free slot while the other one always has a next job.
func TestNoQueueStarves(t *testing.T) {
	with(t, chains, exyron.WorkerConfig{Queues: map[string]int{"work": 2, "other": 1}}, func(b *bench) {
		b.handle("work", func(context.Context, *exyron.Job) (json.RawMessage, error) {
			time.Sleep(time.Second)
			return nil, nil
		})
		b.start()
		list := b.add(nil)
		b.pass(500 * time.Millisecond)
		other := func(job *exyron.Job) { job.Queue = "other" }
		for range 5 {
			list = append(list, b.add(nil, other)...)
		}
		b.pass(5 * time.Second)
		for _, id := range list {
			b.is(id, exyron.StatusCompleted, 1)
		}
		b.clean()
	})
}
