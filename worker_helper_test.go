package exyron_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	exyron "github.com/DragonUncaged/exyron-go"
	"github.com/DragonUncaged/exyron-go/memstore"
)

// call is one call of the store that a worker made.
type call struct {
	name  string
	queue string // of Claim, ClaimWait, CompleteAndClaim, Recover and Paused
	at    time.Duration
	ids   []string // of the claims that were given, or of the jobs that were claimed
	limit int      // of Claim, ClaimWait and Promote
	count bool     // of Release
}

// tap is a store that writes down each call and lets a test change what it does. It hides
// what the store can do besides a Storage; the types pausing, waiting and chaining show it.
type tap struct {
	*memstore.Store
	began time.Time

	mu    sync.Mutex
	calls []call
	// before runs before a call, and the call fails with its error. after can do the same once
	// the call has taken effect, so that its answer is lost.
	before, after func(ctx context.Context, c *call) error
	promoteNext   func(promoted int, next time.Time) time.Time
	behind        atomic.Bool // Promote moves nothing and says that a job is due
	idle          atomic.Bool // ClaimWait returns at once without jobs
}

func (s *tap) do(ctx context.Context, c call, f func(c *call) error) error {
	c.at = time.Since(s.began)
	s.mu.Lock()
	before, after := s.before, s.after
	s.mu.Unlock()
	if before != nil {
		if err := before(ctx, &c); err != nil {
			s.note(c)
			return err
		}
	}
	err := f(&c)
	s.note(c)
	if err == nil && after != nil {
		err = after(ctx, &c)
	}
	return err
}

func (s *tap) note(c call) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls = append(s.calls, c)
}

// set changes before or after while the worker runs.
func (s *tap) set(before, after func(context.Context, *call) error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.before, s.after = before, after
}

// made returns the calls of a method so far.
func (s *tap) made(name string) (list []call) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, c := range s.calls {
		if c.name == name {
			list = append(list, c)
		}
	}
	return list
}

func ids(claims []exyron.Claim) []string {
	list := make([]string, len(claims))
	for i, claim := range claims {
		list[i] = claim.Job.ID
	}
	return list
}

func (s *tap) Claim(ctx context.Context, queue string, limit int) (claims []exyron.Claim, err error) {
	err = s.do(ctx, call{name: "Claim", queue: queue, limit: limit}, func(c *call) (err error) {
		claims, err = s.Store.Claim(ctx, queue, limit)
		c.ids = ids(claims)
		return err
	})
	if err != nil {
		return nil, err
	}
	return claims, nil
}

func (s *tap) Complete(ctx context.Context, claim exyron.Claim, result json.RawMessage) error {
	return s.do(ctx, call{name: "Complete", ids: []string{claim.Job.ID}}, func(*call) error {
		return s.Store.Complete(ctx, claim, result)
	})
}

func (s *tap) Fail(ctx context.Context, claim exyron.Claim, failure exyron.Failure) error {
	return s.do(ctx, call{name: "Fail", ids: []string{claim.Job.ID}}, func(*call) error {
		return s.Store.Fail(ctx, claim, failure)
	})
}

func (s *tap) Release(ctx context.Context, claims []exyron.Claim, count bool) (released []string, err error) {
	err = s.do(ctx, call{name: "Release", ids: ids(claims), count: count}, func(*call) (err error) {
		released, err = s.Store.Release(ctx, claims, count)
		return err
	})
	return released, err
}

func (s *tap) Confirm(ctx context.Context, claims []exyron.Claim) (lost []string, err error) {
	err = s.do(ctx, call{name: "Confirm", ids: ids(claims)}, func(*call) (err error) {
		lost, err = s.Store.Confirm(ctx, claims)
		return err
	})
	return lost, err
}

func (s *tap) Recover(ctx context.Context, queue string, d time.Duration) (recovered []string, err error) {
	err = s.do(ctx, call{name: "Recover", queue: queue}, func(c *call) (err error) {
		if d != time.Minute {
			return fmt.Errorf("the worker recovers jobs after %v", d)
		}
		recovered, err = s.Store.Recover(ctx, queue, d)
		c.ids = recovered
		return err
	})
	return recovered, err
}

func (s *tap) Promote(ctx context.Context, limit int) (promoted int, next time.Time, err error) {
	err = s.do(ctx, call{name: "Promote", limit: limit}, func(*call) (err error) {
		if s.behind.Load() {
			next = time.Now().Add(-time.Millisecond)
			return nil
		}
		promoted, next, err = s.Store.Promote(ctx, limit)
		if err == nil && s.promoteNext != nil {
			next = s.promoteNext(promoted, next)
		}
		return err
	})
	return promoted, next, err
}

func (s *tap) Job(ctx context.Context, id string) (job *exyron.Job, err error) {
	err = s.do(ctx, call{name: "Job", ids: []string{id}}, func(*call) (err error) {
		job, err = s.Store.Job(ctx, id)
		return err
	})
	return job, err
}

func (s *tap) claimWait(ctx context.Context, queue string, limit int) (claims []exyron.Claim, err error) {
	err = s.do(ctx, call{name: "ClaimWait", queue: queue, limit: limit}, func(c *call) (err error) {
		if s.idle.Load() {
			return nil
		}
		claims, err = s.ClaimWait(ctx, queue, limit)
		c.ids = ids(claims)
		return err
	})
	if err != nil {
		return nil, err
	}
	return claims, nil
}

// completeAndClaim notes the id of the job that it claimed.
func (s *tap) completeAndClaim(ctx context.Context, claim exyron.Claim, result json.RawMessage, queue string) (next *exyron.Claim, err error) {
	err = s.do(ctx, call{name: "CompleteAndClaim", queue: queue}, func(c *call) (err error) {
		if next, err = s.CompleteAndClaim(ctx, claim, result, queue); next != nil {
			c.ids = []string{next.Job.ID}
		}
		return err
	})
	if err != nil {
		return nil, err
	}
	return next, nil
}

func (s *tap) paused(ctx context.Context, queue string) (paused bool, err error) {
	err = s.do(ctx, call{name: "Paused", queue: queue}, func(*call) (err error) {
		paused, err = s.Paused(ctx, queue)
		return err
	})
	return paused, err
}

// polled has neither Waiter nor Pauser.
type polled struct{ exyron.Storage }

// pausing can also be asked for a pause.
type pausing struct {
	exyron.Storage
	tap *tap
}

func (s pausing) Pause(ctx context.Context, queue string) (bool, error) {
	return s.tap.Pause(ctx, queue)
}

func (s pausing) Resume(ctx context.Context, queue string) (bool, error) {
	return s.tap.Resume(ctx, queue)
}

func (s pausing) Paused(ctx context.Context, queue string) (bool, error) {
	return s.tap.paused(ctx, queue)
}

// waiting can also wait for a job.
type waiting struct{ pausing }

func (s waiting) ClaimWait(ctx context.Context, queue string, limit int) ([]exyron.Claim, error) {
	return s.tap.claimWait(ctx, queue, limit)
}

// chaining can also claim the next job when it completes one.
type chaining struct{ waiting }

func (s chaining) CompleteAndClaim(ctx context.Context, claim exyron.Claim, result json.RawMessage, queue string) (*exyron.Claim, error) {
	return s.tap.completeAndClaim(ctx, claim, result, queue)
}

// bench is a worker under test, on a store in memory and on the fake clock.
type bench struct {
	*testing.T
	store  *tap
	worker *exyron.Worker
	stop   context.CancelFunc
	result chan error

	mu     sync.Mutex
	events []exyron.Event
	times  []time.Duration // of the events
}

// kind says what the store of a bench can do.
type kind int

const (
	waits  kind = iota // wait and pause
	polls              // neither
	pauses             // only pause
	chains             // wait, pause, and claim the next job with a completion
)

// with runs a test on the fake clock. The test fails if a goroutine is left at its end.
func with(t *testing.T, k kind, config exyron.WorkerConfig, test func(b *bench)) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		b := newBench(t, k, config)
		defer func() {
			b.stop()
			if t.Failed() {
				time.Sleep(48 * time.Hour) // What is left ends, so that the other tests still run.
			}
		}()
		test(b)
	})
}

func newBench(t *testing.T, k kind, config exyron.WorkerConfig) *bench {
	b := &bench{T: t, store: &tap{Store: memstore.New(), began: time.Now()}, result: make(chan error, 1), stop: func() {}}
	var store exyron.Storage
	switch k {
	case waits:
		store = waiting{pausing{b.store, b.store}}
	case chains:
		store = chaining{waiting{pausing{b.store, b.store}}}
	case pauses:
		store = pausing{b.store, b.store}
	case polls:
		store = polled{b.store}
	}
	if config.Queues == nil {
		config.Queues = map[string]int{"work": 1}
	}
	also := config.OnEvent
	config.OnEvent = func(e exyron.Event) {
		b.mu.Lock()
		b.events = append(b.events, e)
		b.times = append(b.times, time.Since(b.store.began))
		b.mu.Unlock()
		if also != nil {
			also(e)
		}
	}
	var err error
	if b.worker, err = exyron.NewWorker(store, config); err != nil {
		t.Fatal(err)
	}
	return b
}

func (b *bench) handle(name string, handler exyron.Handler) {
	b.Helper()
	if err := b.worker.Handle(name, handler); err != nil {
		b.Fatal(err)
	}
}

// start runs the worker in a goroutine.
func (b *bench) start() {
	ctx, stop := context.WithCancel(context.Background())
	b.stop = stop
	go func() { b.result <- b.worker.Run(ctx) }()
	synctest.Wait()
}

// pass lets time go by, and then waits until nothing more happens at that moment.
func (b *bench) pass(d time.Duration) {
	time.Sleep(d)
	synctest.Wait()
}

// end stops the worker, and returns what Run returned and how long that took.
func (b *bench) end() (time.Duration, error) {
	began := time.Now()
	b.stop()
	err := <-b.result
	return time.Since(began), err
}

// clean stops the worker, which has to end cleanly and at once.
func (b *bench) clean() {
	b.Helper()
	if took, err := b.end(); err != nil || took > 0 {
		b.Errorf("Run took %v to stop and returned %v", took, err)
	}
}

// add adds a job for each change, and returns their ids.
func (b *bench) add(changes ...func(*exyron.Job)) []string {
	b.Helper()
	var list []string
	for _, change := range changes {
		job := exyron.NewJob("work", json.RawMessage("null"))
		job.BackoffJitter = new(bool)
		if change != nil {
			change(job)
		}
		if err := b.store.Enqueue(b.Context(), job); err != nil {
			b.Fatal(err)
		}
		list = append(list, job.ID)
	}
	return list
}

func (b *bench) job(id string) *exyron.Job {
	b.Helper()
	job, err := b.store.Store.Job(context.Background(), id)
	if err != nil {
		b.Fatal(err)
	}
	return job
}

// sees checks the kinds of the events so far, without those that are named StoreFailed.
func (b *bench) sees(want ...string) {
	b.Helper()
	synctest.Wait()
	b.mu.Lock()
	defer b.mu.Unlock()
	var got []string
	for _, e := range b.events {
		if name := reflect.TypeOf(e).Name(); name != "StoreFailed" {
			got = append(got, name)
		}
	}
	if !slices.Equal(got, want) {
		b.Errorf("the events are %s, not %s", strings.Join(got, " "), strings.Join(want, " "))
	}
}

// eventsOf returns the events of one type and their times.
func eventsOf[E exyron.Event](b *bench) (list []E, times []time.Duration) {
	synctest.Wait()
	b.mu.Lock()
	defer b.mu.Unlock()
	for i, e := range b.events {
		if e, ok := e.(E); ok {
			list, times = append(list, e), append(times, b.times[i])
		}
	}
	return list, times
}

// is checks the state of a job.
func (b *bench) is(id string, status exyron.Status, attempt int) {
	b.Helper()
	synctest.Wait()
	if job := b.job(id); job.Status != status || job.Attempt != attempt {
		b.Errorf("the job is %s at attempt %d, not %s at %d", job.Status, job.Attempt, status, attempt)
	}
}

var errDown = errors.New("the store is down")

// failing returns a hook that lets calls with these names fail.
func failing(names ...string) func(context.Context, *call) error {
	return func(_ context.Context, c *call) error {
		if slices.Contains(names, c.name) {
			return errDown
		}
		return nil
	}
}

// ok is a handler that does nothing.
func ok(context.Context, *exyron.Job) (json.RawMessage, error) { return nil, nil }

// obedient is a handler that works until its context ends.
func obedient(ctx context.Context, _ *exyron.Job) (json.RawMessage, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}
