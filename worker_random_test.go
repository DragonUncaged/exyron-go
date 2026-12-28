package exyron_test

import (
	"context"
	"encoding/json"
	"errors"
	"math/rand/v2"
	"os"
	"reflect"
	"runtime"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	exyron "github.com/DragonUncaged/exyron-go"
	"github.com/DragonUncaged/exyron-go/memstore"
)

// TestRandomTrouble lets several workers share a store whose calls fail, hang, come late or
// lose their answer, while queues are paused, handlers misbehave, and workers are stopped,
// started and cut off from the store. Each round is about 20 minutes on the fake clock, and
// every other one has a store without faults. It plays a few rounds, or as many as fit into the
// time in EXYRON_RANDOM_RUN, such as "1m".
func TestRandomTrouble(t *testing.T) {
	d := 300 * time.Millisecond
	if text := os.Getenv("EXYRON_RANDOM_RUN"); text != "" {
		var err error
		if d, err = time.ParseDuration(text); err != nil {
			t.Fatal(err)
		}
	}
	var total tally
	rounds := 0
	for began := time.Now(); (time.Since(began) < d || rounds < 2) && !t.Failed(); rounds++ {
		synctest.Test(t, func(t *testing.T) {
			r := &round{T: t, store: memstore.New(), faults: rounds%2 == 0, jobs: map[string]*history{}, barrier: make(chan struct{})}
			r.play()
			total.add(r.tally)
		})
	}
	if total.recovered == 0 || total.faults == 0 || total.cutShort == 0 || total.late == 0 {
		t.Errorf("the rounds were too quiet: %+v", total)
	}
	t.Logf("%d rounds: %+v", rounds, total)
}

// tally counts what happened, to tell whether a run was worth something.
type tally struct {
	jobs, runs, recovered, faults, pauses, workers, cutOff, cutShort, late, stranded int
}

func (t *tally) add(o tally) {
	to, from := reflect.ValueOf(t).Elem(), reflect.ValueOf(o)
	for i := range from.NumField() {
		*(*int)(to.Field(i).Addr().UnsafePointer()) += int(from.Field(i).Int())
	}
}

// history is what is known about a job. Times are those of the store.
type history struct {
	ends       int // how often it was completed or went to the dead letters
	recoveries int
	attempt    int // of the last run
	since      int // recoveries before the last run
	started    bool
}

type round struct {
	*testing.T
	store   *memstore.Store
	faults  bool
	barrier chan struct{} // closed when all slots of the last worker are in use at once

	mu      sync.Mutex
	jobs    map[string]*history
	calm    bool // no more trouble
	inside  int  // jobs in the barrier
	outage  time.Time
	tally   tally
	workers sync.WaitGroup
}

const slotsEach = 4

func (r *round) play() {
	ctx := context.Background()
	survivor, stopSurvivor := context.WithCancel(ctx)
	r.work(survivor, 25*time.Second, 0)
	var others sync.WaitGroup
	for range 3 {
		others.Go(func() {
			for range 8 {
				ctx, stop := context.WithTimeout(ctx, random(2*time.Minute))
				cutOff := time.Duration(0)
				if below(4) == 0 {
					cutOff = random(2 * time.Minute)
				}
				<-r.work(ctx, 1+random(20*time.Second), cutOff)
				stop()
			}
		})
	}
	others.Go(func() {
		for range 400 {
			r.add("a", "b")
			time.Sleep(random(4 * time.Second))
		}
	})
	others.Go(func() {
		for range 20 {
			time.Sleep(random(time.Minute))
			_, _ = r.store.Pause(ctx, "a")
			time.Sleep(random(10 * time.Second))
			_, _ = r.store.Resume(ctx, "a")
			r.count(func(t *tally) { t.pauses++ })
			if r.faults && below(4) == 0 {
				r.mu.Lock()
				r.outage = time.Now().Add(random(100 * time.Second))
				r.mu.Unlock()
			}
		}
	})
	others.Wait()

	// From here on nothing goes wrong, and the worker that saw it all has to finish the work.
	r.mu.Lock()
	r.calm = true
	r.mu.Unlock()
	time.Sleep(time.Hour)
	synctest.Wait()
	r.mu.Lock()
	for id, h := range r.jobs {
		job, err := r.store.Job(ctx, id)
		if err != nil || h.ends != 1 || job.Status != exyron.StatusCompleted && job.Status != exyron.StatusDead {
			r.Errorf("job %s ended %d times: %+v, %v", id, h.ends, job, err)
		}
	}
	r.tally.jobs += len(r.jobs)
	r.mu.Unlock()

	// It still has all its slots: these jobs wait for each other.
	for range slotsEach {
		r.add("barrier")
	}
	time.Sleep(time.Minute)
	select {
	case <-r.barrier:
	default:
		r.Error("the last worker has lost a slot")
	}
	stopSurvivor()
	r.workers.Wait()
}

func random(most time.Duration) time.Duration { return rand.N(most) } //nolint:gosec // no secret

func below(n int) int { return rand.IntN(n) } //nolint:gosec // no secret

func (r *round) count(f func(*tally)) {
	r.mu.Lock()
	defer r.mu.Unlock()
	f(&r.tally)
}

func (r *round) add(queues ...string) {
	job := exyron.NewJob("any", json.RawMessage("null"))
	job.Queue = queues[below(len(queues))]
	job.Timeout = time.Second + random(time.Minute)
	if below(3) == 0 && job.Queue != "barrier" {
		job.RunAt = time.Now().Add(random(time.Minute))
	}
	r.mu.Lock()
	r.jobs[job.ID] = &history{}
	r.mu.Unlock()
	if err := r.store.Enqueue(context.Background(), job); err != nil {
		r.Error(err)
	}
}

// work starts a worker and checks how it ends. After cutOff, none of its calls reaches the store.
func (r *round) work(ctx context.Context, timeout, cutOff time.Duration) <-chan struct{} {
	var mu sync.Mutex
	open := map[exyron.JobInfo]int{} // starts without an end
	store := &troubled{Store: r.store, round: r}
	if cutOff > 0 {
		store.cutOff = time.Now().Add(cutOff)
		r.count(func(t *tally) { t.cutOff++ })
	}
	r.count(func(t *tally) { t.workers++ })
	worker, err := exyron.NewWorker(store, exyron.WorkerConfig{
		Queues:          map[string]int{"a": slotsEach, "b": slotsEach, "barrier": slotsEach},
		ShutdownTimeout: timeout,
		OnEvent: func(e exyron.Event) {
			mu.Lock()
			defer mu.Unlock()
			switch e := e.(type) {
			case exyron.JobStarted:
				open[e.JobInfo]++
			case exyron.JobCompleted:
				open[e.JobInfo]--
			case exyron.JobRetried:
				open[e.JobInfo]--
			case exyron.JobDead:
				open[e.JobInfo]--
			case exyron.JobReturned:
				open[e.JobInfo]--
			case exyron.JobClaimLost:
				open[e.JobInfo]--
			case exyron.OutcomeNotStored:
				open[e.JobInfo]--
			}
		},
	})
	if err != nil {
		r.Error(err)
	}
	running := map[string]map[*exyron.Job]func() error{"a": {}, "b": {}, "barrier": {}} // the Err of each context
	if err := worker.Handle("any", func(ctx context.Context, job *exyron.Job) (json.RawMessage, error) {
		mu.Lock()
		here := running[job.Queue]
		here[job] = ctx.Err
		for other, ended := range here { // One whose context ended has given up its slot.
			if ended() != nil {
				delete(here, other)
			}
		}
		if len(here) > slotsEach {
			r.Errorf("%d jobs of one queue run at a time", len(here))
		}
		mu.Unlock()
		defer func() {
			mu.Lock()
			delete(here, job)
			mu.Unlock()
		}()
		return r.handle(ctx, job)
	}); err != nil {
		r.Error(err)
	}

	done := make(chan struct{})
	r.workers.Go(func() {
		defer close(done)
		stopped := make(chan time.Time, 1)
		context.AfterFunc(ctx, func() { stopped <- time.Now() })
		err := worker.Run(ctx)
		if took := time.Since(<-stopped); took > timeout+5*time.Second {
			r.Errorf("Run took %v to stop with a timeout of %v", took, timeout)
		}
		var bad *exyron.ShutdownError
		if err != nil && !errors.As(err, &bad) {
			r.Errorf("Run returned %v", err)
		}
		if bad == nil {
			bad = &exyron.ShutdownError{}
		}
		r.count(func(t *tally) { t.cutShort += bad.TimedOut; t.stranded += bad.Stranded; t.late += bad.Handlers })
		mu.Lock()
		defer mu.Unlock()
		missing := 0
		for info, n := range open {
			if missing += n; n < 0 {
				r.Errorf("%+v has more ends than starts", info)
			}
		}
		if missing > bad.Stranded {
			r.Errorf("%d jobs have a start and no end, and %d are stranded", missing, bad.Stranded)
		}
	})
	return done
}

// handle does what a handler can do, and checks whether it may run at all.
func (r *round) handle(ctx context.Context, job *exyron.Job) (json.RawMessage, error) {
	r.mu.Lock()
	h := r.jobs[job.ID]
	r.tally.runs++
	switch {
	case time.Now().Before(job.RunAt):
		r.Errorf("job %s starts %v too early", job.ID, time.Until(job.RunAt))
	case h.ends > 0:
		r.Errorf("job %s starts after it ended", job.ID)
	case job.Attempt < h.attempt, job.Attempt == h.attempt && h.recoveries == h.since:
		r.Errorf("job %s runs attempt %d again although nobody recovered it", job.ID, job.Attempt)
	}
	h.attempt, h.since, h.started = job.Attempt, h.recoveries, true
	calm := r.calm
	if job.Queue == "barrier" {
		if r.inside++; r.inside == slotsEach {
			close(r.barrier)
		}
	}
	r.mu.Unlock()
	if job.Queue == "barrier" {
		<-r.barrier
		return nil, nil
	}

	select {
	case <-ctx.Done():
	case <-time.After(random(3 * time.Second)):
	}
	if calm {
		return json.RawMessage(`"ok"`), nil
	}
	switch below(12) {
	case 0:
		return nil, errors.New("no luck")
	case 1:
		panic("oh no")
	case 2:
		runtime.Goexit()
	case 3:
		return json.RawMessage("{"), nil
	case 4:
		return nil, exyron.Permanent(errors.New("never"))
	case 5:
		return nil, exyron.RetryAfter(random(20*time.Second), nil)
	case 6:
		time.Sleep(random(3 * time.Minute)) // It ignores its context.
	case 7:
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return json.RawMessage(`"ok"`), nil
}

// troubled is the way of one worker to the store.
type troubled struct {
	*memstore.Store
	round  *round
	cutOff time.Time
}

var errTrouble = errors.New("no connection")

// do makes a call, or not. effect runs after it, together with it if locked is true.
func (s *troubled) do(ctx context.Context, locked bool, f func() error, effect func()) error {
	r := s.round
	r.mu.Lock()
	off := !s.cutOff.IsZero() && time.Now().After(s.cutOff) || time.Now().Before(r.outage) && !r.calm
	kind := 99
	if r.faults && !r.calm {
		kind = below(40)
	}
	if kind < 6 {
		r.tally.faults++
	}
	r.mu.Unlock()
	switch {
	case off, kind == 0:
		return errTrouble
	case kind == 1:
		<-ctx.Done()
		return ctx.Err()
	case kind == 2:
		time.Sleep(random(15 * time.Second)) // It ignores its context.
	}
	if locked {
		r.mu.Lock()
	}
	err := f()
	if !locked {
		r.mu.Lock()
	}
	if err == nil {
		effect()
	}
	r.mu.Unlock()
	switch kind {
	case 3:
		return errTrouble // The answer is lost.
	case 4:
		time.Sleep(random(15 * time.Second)) // It comes late.
	case 5:
		<-ctx.Done()
		return ctx.Err()
	}
	return err
}

func (s *troubled) ClaimWait(ctx context.Context, queue string, limit int) (claims []exyron.Claim, err error) {
	err = s.do(ctx, false, func() (err error) {
		claims, err = s.Store.ClaimWait(ctx, queue, limit)
		return err
	}, func() {
		for _, claim := range claims {
			s.round.jobs[claim.Job.ID].started = false
		}
	})
	if err != nil {
		return nil, err
	}
	return claims, nil
}

func (s *troubled) Complete(ctx context.Context, claim exyron.Claim, result json.RawMessage) error {
	return s.do(ctx, true, func() error { return s.Store.Complete(ctx, claim, result) },
		func() { s.round.jobs[claim.Job.ID].ends++ })
}

func (s *troubled) CompleteAndClaim(ctx context.Context, claim exyron.Claim, result json.RawMessage, queue string) (next *exyron.Claim, err error) {
	err = s.do(ctx, true, func() (err error) {
		next, err = s.Store.CompleteAndClaim(ctx, claim, result, queue)
		return err
	}, func() {
		s.round.jobs[claim.Job.ID].ends++
		if next != nil {
			s.round.jobs[next.Job.ID].started = false
		}
	})
	if err != nil {
		return nil, err
	}
	return next, nil
}

func (s *troubled) Fail(ctx context.Context, claim exyron.Claim, failure exyron.Failure) error {
	return s.do(ctx, true, func() error { return s.Store.Fail(ctx, claim, failure) }, func() {
		if failure.Status == exyron.StatusDead {
			s.round.jobs[claim.Job.ID].ends++
		}
	})
}

func (s *troubled) Release(ctx context.Context, claims []exyron.Claim, count bool) (released []string, err error) {
	err = s.do(ctx, true, func() (err error) {
		released, err = s.Store.Release(ctx, claims, count)
		return err
	}, func() {
		for _, id := range released {
			if s.round.jobs[id].started != count {
				s.round.Errorf("job %s was given back with count=%v, but started=%v", id, count, !count)
			}
		}
	})
	return released, err
}

func (s *troubled) Confirm(ctx context.Context, claims []exyron.Claim) (lost []string, err error) {
	err = s.do(ctx, false, func() (err error) {
		lost, err = s.Store.Confirm(ctx, claims)
		return err
	}, func() {})
	return lost, err
}

func (s *troubled) Recover(ctx context.Context, queue string, d time.Duration) (recovered []string, err error) {
	err = s.do(ctx, true, func() (err error) {
		recovered, err = s.Store.Recover(ctx, queue, d)
		return err
	}, func() {
		for _, id := range recovered {
			s.round.jobs[id].recoveries++
		}
		s.round.tally.recovered += len(recovered)
	})
	return recovered, err
}

func (s *troubled) Promote(ctx context.Context, limit int) (promoted int, next time.Time, err error) {
	err = s.do(ctx, false, func() (err error) {
		promoted, next, err = s.Store.Promote(ctx, limit)
		return err
	}, func() {})
	return promoted, next, err
}

func (s *troubled) Paused(ctx context.Context, queue string) (paused bool, err error) {
	err = s.do(ctx, false, func() (err error) {
		paused, err = s.Store.Paused(ctx, queue)
		return err
	}, func() {})
	return paused, err
}

func (s *troubled) Job(ctx context.Context, id string) (job *exyron.Job, err error) {
	err = s.do(ctx, false, func() (err error) {
		job, err = s.Store.Job(ctx, id)
		return err
	}, func() {})
	return job, err
}
