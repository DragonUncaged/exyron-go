package memstore_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	exyron "github.com/DragonUncaged/exyron-go"
	"github.com/DragonUncaged/exyron-go/memstore"
	"github.com/DragonUncaged/exyron-go/storagetest"
)

func TestStorage(t *testing.T) {
	storagetest.Run(t, func(*testing.T) exyron.Storage { return memstore.New() })
}

func Example() {
	ctx := context.Background()
	store := memstore.New()
	defer func() { _ = store.Close() }()

	job := exyron.NewJob("greet", json.RawMessage(`{"name":"Ada"}`))
	if err := store.Enqueue(ctx, job); err != nil {
		panic(err)
	}
	claims, err := store.Claim(ctx, "greet", 10)
	if err != nil {
		panic(err)
	}
	for _, claim := range claims {
		if err := store.Complete(ctx, claim, json.RawMessage(`"Hello"`)); err != nil {
			panic(err)
		}
	}
	job, err = store.Job(ctx, job.ID)
	fmt.Println(job.Status, string(job.Result), err)
	// Output: completed "Hello" <nil>
}

// tester calls a store and ends the test if a call fails.
type tester struct {
	*testing.T
	*memstore.Store
}

func newTester(t *testing.T) tester {
	store := memstore.New()
	t.Cleanup(func() { _ = store.Close() })
	return tester{t, store}
}

func (t tester) ok(err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// add adds a job whose id is its name.
func (t tester) add(id string, change ...func(*exyron.Job)) {
	t.Helper()
	job := exyron.NewJob("work", json.RawMessage("1"))
	job.ID = id
	for _, f := range change {
		f(job)
	}
	t.ok(t.Enqueue(t.Context(), job))
}

func (t tester) claim(limit int) []exyron.Claim {
	t.Helper()
	claims, err := t.Claim(t.Context(), "work", limit)
	t.ok(err)
	return claims
}

func (t tester) again(claim exyron.Claim, delay time.Duration) {
	t.Helper()
	t.ok(t.Fail(t.Context(), claim, exyron.Failure{Status: exyron.StatusPending, Delay: delay}))
}

// claims checks which jobs come out, in their order.
func (t tester) claims(want ...string) {
	t.Helper()
	var got []string
	for _, claim := range t.claim(100) {
		got = append(got, claim.Job.ID)
	}
	if !slices.Equal(got, want) {
		t.Errorf("Claim returned %q, want %q", got, want)
	}
}

func (t tester) promotes(limit, want int, wantNext time.Time) {
	t.Helper()
	promoted, next, err := t.Promote(t.Context(), limit)
	t.ok(err)
	if promoted != want || !next.Equal(wantNext) {
		t.Errorf("Promote(%d) returned %d and %v, want %d and %v", limit, promoted, next, want, wantNext)
	}
}

func runAt(at time.Time) func(*exyron.Job) { return func(j *exyron.Job) { j.RunAt = at } }

// Where stores may differ, this one goes by the time of arrival, as Redis does.
func TestOrderIsThatOfArrival(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := newTester(t)
		s.add("first")
		s.add("older", func(j *exyron.Job) { j.CreatedAt = j.CreatedAt.Add(-time.Hour) })
		again := s.claim(1)[0]
		s.add("third")
		s.again(again, 0)
		s.claims("older", "third", "first")

		now := time.Now()
		s.add("due second", runAt(now.Add(2*time.Second)))
		s.add("due second too", runAt(now.Add(2*time.Second)))
		s.add("due first", runAt(now.Add(time.Second)))
		s.add("waiting")
		time.Sleep(3 * time.Second)
		s.promotes(1, 1, now.Add(2*time.Second))
		s.add("added later")
		s.promotes(1, 1, now.Add(2*time.Second))
		s.promotes(5, 1, time.Time{})
		s.claims("waiting", "due first", "added later", "due second", "due second too")
	})
}

func TestTimesAreExact(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := newTester(t)
		start := time.Now()
		s.add("added", runAt(start.Add(time.Hour+time.Microsecond))) // rounded up to a whole millisecond
		s.add("retried")
		s.again(s.claim(1)[0], time.Minute-time.Microsecond)

		s.promotes(9, 0, start.Add(time.Minute))
		time.Sleep(time.Minute - time.Nanosecond)
		s.promotes(9, 0, start.Add(time.Minute))
		s.claims()
		time.Sleep(time.Nanosecond)
		s.promotes(9, 1, start.Add(time.Hour+time.Millisecond))
		s.claims("retried")
		time.Sleep(time.Until(start.Add(time.Hour + time.Millisecond - time.Nanosecond)))
		s.promotes(9, 0, start.Add(time.Hour+time.Millisecond))
		time.Sleep(time.Nanosecond)
		s.promotes(9, 1, time.Time{})
		s.claims("added")

		// Now both are active: one for an hour, the other for no time.
		for _, step := range []struct {
			age  time.Duration
			want []string
		}{
			{time.Hour, nil},
			{59*time.Minute + time.Millisecond, []string{"retried"}},
			{1, nil},
			{0, []string{"added"}},
		} {
			recovered, err := s.Recover(t.Context(), "work", step.age)
			s.ok(err)
			if !slices.Equal(recovered, step.want) {
				t.Errorf("Recover(%v) returned %q, want %q", step.age, recovered, step.want)
			}
		}
	})
}

func TestRetryDelayBetweenMilliseconds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := newTester(t)
		s.add("retried")
		claim := s.claim(1)[0]
		start := time.Now()
		time.Sleep(100 * time.Microsecond)
		s.again(claim, 500*time.Microsecond)

		due := start.Add(2 * time.Millisecond)
		time.Sleep(time.Until(start.Add(time.Millisecond)))
		s.promotes(1, 0, due)
		s.claims()
		time.Sleep(time.Until(due))
		s.promotes(1, 1, time.Time{})
		s.claims("retried")
	})
}

// A job that was due when it was added is ready at once, also in the millisecond it is due in.
func TestDueNowIsReady(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		time.Sleep(time.Microsecond)
		s := newTester(t)
		s.add("now", runAt(time.Now()))
		s.claims("now")
	})
}

func TestClaimTokenIsSpecificToItsStore(t *testing.T) {
	first := newTester(t)
	first.add("same")
	stale := first.claim(1)[0]
	first.ok(first.Close())

	second := newTester(t)
	second.add("same")
	current := second.claim(1)[0]
	if err := second.Complete(t.Context(), stale, nil); !errors.Is(err, exyron.ErrClaimLost) {
		t.Fatalf("Complete with a claim from the old store returned %v, want ErrClaimLost", err)
	}
	second.ok(second.Complete(t.Context(), current, nil))
}

func TestEnqueueAddsAllOrNone(t *testing.T) {
	s := newTester(t)
	s.add("taken")
	jobs := []*exyron.Job{exyron.NewJob("work", json.RawMessage("1")), exyron.NewJob("work", json.RawMessage("1"))}
	jobs[1].ID = "taken"
	if err := s.Enqueue(t.Context(), jobs...); !errors.Is(err, exyron.ErrJobExists) {
		t.Errorf("Enqueue returned %v", err)
	}
	s.claims("taken")
	jobs[1].ID = "free"
	s.ok(s.Enqueue(t.Context(), jobs...)) // Neither id was used up.
	s.claims(jobs[0].ID, "free")
}

// Whoever ends many claims has to see from the error which one it was.
func TestErrorsNameTheJob(t *testing.T) {
	store := newTester(t)
	store.add("mail 7")
	claims, err := store.Claim(t.Context(), "work", 1)
	store.ok(err)
	late := exyron.Claim{Job: claims[0].Job, Token: "late"}
	again := exyron.NewJob("work", json.RawMessage("1"))
	again.ID = "mail 7"
	_, unknown := store.Job(t.Context(), "mail 8")
	for want, err := range map[string]error{
		`job "mail 7": invalid job: the result is not valid JSON in UTF-8`: store.Complete(t.Context(), claims[0], json.RawMessage("{")),
		`job "mail 7" cannot become "active" after a run that failed`:      store.Fail(t.Context(), claims[0], exyron.Failure{Status: exyron.StatusActive}),
		`the claim on the job is lost: "mail 7"`:                           store.Complete(t.Context(), late, nil),
		`the job already exists: "mail 7"`:                                 store.Enqueue(t.Context(), again),
		`the job was not found: "mail 8"`:                                  unknown,
	} {
		if err == nil || err.Error() != want {
			t.Errorf("the error is %v, want %s", err, want)
		}
	}
}

// After each step, no call may wait while there is a job for it. The bubble also fails if a
// goroutine is left at the end.
func TestNoCallWaitsBesideAJob(t *testing.T) {
	for seed := range uint64(200) {
		synctest.Test(t, func(t *testing.T) {
			random := rand.New(rand.NewPCG(seed, 0)) //nolint:gosec // The steps have to repeat.
			s := newTester(t)
			var (
				waits   = map[int]context.CancelFunc{}
				results = make(chan int, 1000)
				held    []exyron.Claim
				paused  bool
			)
			claims := make(chan []exyron.Claim, 1000)
			for step := range 60 {
				switch random.IntN(8) {
				case 0, 1:
					ctx, cancel := context.WithCancel(t.Context())
					waits[step] = cancel
					limit := 1 + random.IntN(3)
					go func() {
						got, err := s.ClaimWait(ctx, "work", limit)
						if (err == nil) != (len(got) > 0) {
							t.Errorf("ClaimWait returned %d jobs and the error %v", len(got), err)
						}
						claims <- got
						results <- step
					}()
				case 2, 3:
					for i := range 1 + random.IntN(4) {
						s.add(fmt.Sprint(step, "-", i))
					}
				case 4: // at the same moment as whatever wakes the call
					for step, cancel := range waits {
						s.add(fmt.Sprint("beside the end of ", step, " in ", len(held), " ", random.Uint64()))
						cancel()
						break
					}
				case 5:
					held = append(held, s.claim(2)...)
				case 6:
					_, err := s.Release(t.Context(), held, false)
					s.ok(err)
					held = nil
				case 7:
					var err error
					if paused = !paused; paused {
						_, err = s.Pause(t.Context(), "work")
					} else {
						_, err = s.Resume(t.Context(), "work")
					}
					s.ok(err)
				}
				synctest.Wait()
				for len(results) > 0 {
					step := <-results
					waits[step]()
					delete(waits, step)
					held = append(held, <-claims...)
				}
				if ready := s.claim(100); len(ready) > 0 {
					if len(waits) > 0 {
						t.Fatalf("seed %d, step %d: %d calls wait beside %d jobs", seed, step, len(waits), len(ready))
					}
					_, err := s.Release(t.Context(), ready, false)
					s.ok(err)
				}
			}
			s.ok(s.Close()) // This ends the calls that still wait.
		})
	}
}
