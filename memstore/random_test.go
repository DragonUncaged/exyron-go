package memstore_test

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"math/rand/v2"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	exyron "github.com/DragonUncaged/exyron-go"
	"github.com/DragonUncaged/exyron-go/memstore"
)

// TestRandomUse lets many goroutines use one store, and checks afterwards from their notes
// that each job ended once, that none came out too early, too late or twice at a time, and
// that a pause held. It runs for a short time, or for as long as EXYRON_RANDOM_RUN says, such
// as "1m".
func TestRandomUse(t *testing.T) {
	d := 300 * time.Millisecond
	if text := os.Getenv("EXYRON_RANDOM_RUN"); text != "" {
		var err error
		if d, err = time.ParseDuration(text); err != nil {
			t.Fatal(err)
		}
	}
	r := &randomRun{store: memstore.New(), added: map[string]note{}, ends: map[string]note{}, recovers: map[string][]note{}}
	r.run(t, d)
	r.checkJobs(t)
	r.checkOrder(t)
	if r.pauses == 0 || len(r.recovers) == 0 {
		t.Errorf("the run was too short: %d pauses, %d recovered jobs", r.pauses, len(r.recovers))
	}
	t.Logf("%d jobs, %d claims, %d recovered jobs, %d pauses", len(r.added), len(r.claims), len(r.recovers), r.pauses)
	if err := r.store.Close(); err != nil {
		t.Error(err)
	}
}

const (
	pausedQueue    = "c"
	unconfirmed    = 50 * time.Millisecond
	mostUnfinished = 300
)

// span says when a call ran, in steps of a counter that all goroutines share: a call with a
// smaller end than the start of another one was over before that began.
type span struct{ start, end int64 }

// note is what a goroutine keeps about a call that changed a job.
type note struct {
	span
	began, returned time.Time
	job             *exyron.Job
	token           string
	batch           int64           // the claims of one call have the same
	failure         *exyron.Failure // for an end with Fail
	released        bool            // for an end with Release
	counted         bool            // whether Release counted an attempt
}

func (n note) terminal() bool {
	return !n.released && (n.failure == nil || n.failure.Status != exyron.StatusPending)
}

type randomRun struct {
	store  *memstore.Store
	clock  atomic.Int64
	open   atomic.Int64 // jobs that were added and have not ended
	adding atomic.Bool

	mu       sync.Mutex
	added    map[string]note // by id
	claims   []note
	ends     map[string]note   // by token
	recovers map[string][]note // by id
	windows  []span            // the pauses of pausedQueue
	pauses   int
}

// call runs f and returns when it did.
func (r *randomRun) call(f func()) note {
	n := note{began: time.Now()}
	n.start = r.clock.Add(1)
	f()
	n.end = r.clock.Add(1)
	n.returned = time.Now()
	return n
}

func (r *randomRun) run(t *testing.T, d time.Duration) {
	ctx, stop := context.WithTimeout(t.Context(), d+30*time.Second)
	defer stop()
	r.adding.Store(true)
	var adders, workers, keepers sync.WaitGroup
	for range 3 {
		adders.Go(func() { r.add(ctx, t, time.Now().Add(d)) })
	}
	for i := range 12 {
		workers.Go(func() { r.work(ctx, t, i%3 == 0) })
	}
	keep, stopKeeping := context.WithCancel(ctx)
	keepers.Go(func() { r.promote(keep, t) })
	keepers.Go(func() { r.recover(keep, t) })
	keepers.Go(func() { r.pause(keep, t) })
	adders.Wait()
	r.adding.Store(false)
	workers.Wait()
	stopKeeping()
	keepers.Wait()
	if left := r.open.Load(); left != 0 {
		t.Errorf("%d jobs did not end", left)
	}
}

func (r *randomRun) add(ctx context.Context, t *testing.T, until time.Time) {
	for time.Now().Before(until) && ctx.Err() == nil {
		if r.open.Load() > mostUnfinished {
			time.Sleep(100 * time.Microsecond)
			continue
		}
		jobs := make([]*exyron.Job, 1+rand.IntN(4)) //nolint:gosec // Any number will do.
		for i := range jobs {
			jobs[i] = exyron.NewJob("work", json.RawMessage("1"))
			jobs[i].Queue = pickAny("a", "b", pausedQueue)
			jobs[i].Priority = pickAny(0.0, 0, 0, 5, -1)
			if pickAny(true, false, false, false) {
				jobs[i].RunAt = time.Now().Add(pickAny(-time.Second, 500*time.Microsecond, 3*time.Millisecond, 20*time.Millisecond))
			}
		}
		// Count first: a worker may end the job before the call returns.
		r.open.Add(int64(len(jobs)))
		var err error
		n := r.call(func() { err = r.store.Enqueue(ctx, jobs...) })
		if err != nil {
			t.Error(err)
			return
		}
		r.mu.Lock()
		for _, job := range jobs {
			n := n
			n.job = job
			r.added[job.ID] = n
		}
		r.mu.Unlock()
		time.Sleep(time.Millisecond)
	}
}

func (r *randomRun) work(ctx context.Context, t *testing.T, wait bool) {
	for ctx.Err() == nil && (r.adding.Load() || r.open.Load() > 0) {
		queue, limit := pickAny("a", "b", pausedQueue), pickAny(1, 1, 2, 5)
		var claims []exyron.Claim
		var err error
		n := r.call(func() {
			if !wait {
				claims, err = r.store.Claim(ctx, queue, limit)
				return
			}
			short, cancel := context.WithTimeout(ctx, pickAny(100*time.Microsecond, 2*time.Millisecond))
			defer cancel()
			if claims, err = r.store.ClaimWait(short, queue, limit); errors.Is(err, context.DeadlineExceeded) {
				err = nil
			}
		})
		if err != nil {
			t.Error(err)
			return
		}
		n.batch = n.start
		r.mu.Lock()
		for _, claim := range claims {
			n := n
			n.job, n.token = claim.Job, claim.Token
			r.claims = append(r.claims, n)
		}
		r.mu.Unlock()
		if len(claims) == 0 {
			time.Sleep(50 * time.Microsecond)
		}
		for _, claim := range claims {
			r.end(ctx, t, claim)
		}
	}
}

// end ends a claim in one of all ways, or forgets it, or comes back late, so that it has
// to be recovered.
func (r *randomRun) end(ctx context.Context, t *testing.T, claim exyron.Claim) {
	how := rand.IntN(100) //nolint:gosec // Any way will do.
	if how == 0 {
		if pickAny(true, false) {
			return
		}
		time.Sleep(2 * unconfirmed) // It comes back when someone else may have the job.
	}
	if how < 10 {
		if _, err := r.store.Confirm(ctx, []exyron.Claim{claim}); err != nil {
			t.Error(err)
		}
	}
	var err error
	var failure *exyron.Failure
	released, counted := false, how%2 == 0
	n := r.call(func() {
		switch {
		case how < 15:
			failure = &exyron.Failure{Status: exyron.StatusPending}
		case how < 25:
			failure = &exyron.Failure{Status: exyron.StatusPending, Delay: pickAny(100*time.Microsecond, 3*time.Millisecond, 15*time.Millisecond)}
		case how < 30:
			failure = &exyron.Failure{Status: pickAny(exyron.StatusDead, exyron.StatusFailed)}
		case how < 45:
			var ids []string
			ids, err = r.store.Release(ctx, []exyron.Claim{claim}, counted)
			if released = true; err == nil && len(ids) == 0 {
				err = exyron.ErrClaimLost
			}
			return
		default:
			err = r.store.Complete(ctx, claim, nil)
			return
		}
		err = r.store.Fail(ctx, claim, *failure)
	})
	if errors.Is(err, exyron.ErrClaimLost) {
		return // The notes have to show that it was recovered.
	}
	if err != nil {
		t.Error(err)
		return
	}
	n.failure, n.released, n.counted = failure, released, released && counted
	r.mu.Lock()
	r.ends[claim.Token] = n
	r.mu.Unlock()
	if n.terminal() {
		r.open.Add(-1)
	}
}

func (r *randomRun) promote(ctx context.Context, t *testing.T) {
	for ctx.Err() == nil {
		if _, _, err := r.store.Promote(ctx, pickAny(1, 5, 50)); err != nil && ctx.Err() == nil {
			t.Error(err)
		}
		time.Sleep(200 * time.Microsecond)
	}
}

func (r *randomRun) recover(ctx context.Context, t *testing.T) {
	for ctx.Err() == nil {
		for _, queue := range []string{"a", "b", pausedQueue} {
			var ids []string
			var err error
			n := r.call(func() { ids, err = r.store.Recover(ctx, queue, unconfirmed) })
			if err != nil && ctx.Err() == nil {
				t.Error(err)
			}
			r.mu.Lock()
			for _, id := range ids {
				r.recovers[id] = append(r.recovers[id], n)
			}
			r.mu.Unlock()
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func (r *randomRun) pause(ctx context.Context, t *testing.T) {
	for ctx.Err() == nil {
		var err error
		pause := r.call(func() { _, err = r.store.Pause(ctx, pausedQueue) })
		if err != nil {
			break
		}
		time.Sleep(3 * time.Millisecond)
		resume := r.call(func() { _, err = r.store.Resume(context.WithoutCancel(ctx), pausedQueue) })
		if err != nil {
			t.Error(err)
		}
		r.windows = append(r.windows, span{pause.end, resume.start})
		r.pauses++
		time.Sleep(10 * time.Millisecond)
	}
}

// byToken sorts the claims in the order in which they were made. The number in a token of this
// store goes up with each claim.
func byToken(a, b note) int {
	number := func(n note) int {
		i, _ := strconv.Atoi(n.token[strings.LastIndex(n.token, ":")+1:])
		return i
	}
	return number(a) - number(b)
}

// checkJobs follows each job through its claims.
func (r *randomRun) checkJobs(t *testing.T) {
	slices.SortFunc(r.claims, byToken)
	byJob := map[string][]note{}
	for _, claim := range r.claims {
		byJob[claim.job.ID] = append(byJob[claim.job.ID], claim)
	}
	for id, added := range r.added {
		due, attempt, recovers := added.job.RunAt, 1, r.recovers[id]
		for i, claim := range byJob[id] {
			if early := due.Sub(claim.returned); early > 0 {
				t.Errorf("job %s came out %v too early", id, early)
			}
			if claim.job.Attempt != attempt {
				t.Errorf("job %s has attempt %d, want %d", id, claim.job.Attempt, attempt)
			}
			end, ended := r.ends[claim.token]
			switch last := i == len(byJob[id])-1; {
			case !ended && len(recovers) == 0:
				t.Errorf("job %s was neither ended nor recovered under the claim %s", id, claim.token)
			case !ended:
				if age := recovers[0].returned.Sub(claim.began); age < unconfirmed {
					t.Errorf("job %s was recovered %v after its claim", id, age)
				}
				recovers = recovers[1:]
			case end.terminal() != last:
				t.Errorf("job %s ended with its claim %d of %d", id, i+1, len(byJob[id]))
			case end.failure != nil:
				attempt++
				if due = (time.Time{}); end.failure.Delay > 0 {
					due = end.began.Add(end.failure.Delay)
				}
			case end.counted:
				attempt++
			}
		}
		if len(byJob[id]) == 0 || len(recovers) > 0 {
			t.Errorf("job %s was claimed %d times and recovered %d times more than that", id, len(byJob[id]), len(recovers))
		}
	}
}

// stay is the time that a job was ready in its queue, up to a claim.
type stay struct {
	claim note
	place span  // when it arrived
	ready int64 // when it was surely ready
}

// checkOrder looks for a job that was left behind: it was ready before a call began that took
// a job which goes after it, and was taken by a call that began when that one was over.
func (r *randomRun) checkOrder(t *testing.T) {
	stays := map[string][]stay{}
	previous := map[string]stay{} // by job
	for _, claim := range r.claims {
		id, queue := claim.job.ID, claim.job.Queue
		added := r.added[id]
		s := stay{claim, added.span, added.end}
		// When a delayed job is promoted, or a job is recovered, nobody notes the time.
		delayed := added.job.RunAt.After(added.began)
		if before, ok := previous[id]; ok {
			end, ended := r.ends[before.claim.token]
			s.ready, delayed = end.end, false
			if ended && end.failure != nil {
				s.place, delayed = end.span, end.failure.Delay > 0
			} else {
				s.place = before.place
			}
			if !ended {
				s.ready = math.MaxInt64
			}
		}
		if delayed {
			s.place.end, s.ready = math.MaxInt64, math.MaxInt64
		}
		previous[id] = s
		stays[queue] = append(stays[queue], s)
	}

	goesFirst := func(a, b stay) bool {
		if a.claim.job.Priority != b.claim.job.Priority {
			return a.claim.job.Priority > b.claim.job.Priority
		}
		return a.place.end < b.place.start
	}
	for queue, list := range stays {
		for i := 1; i < len(list); i++ {
			if a, b := list[i-1], list[i]; a.claim.batch == b.claim.batch && goesFirst(b, a) {
				t.Errorf("queue %s: one call returned %s before %s", queue, a.claim.job.ID, b.claim.job.ID)
			}
		}
		slices.SortFunc(list, func(a, b stay) int { return int(a.claim.start - b.claim.start) })
		for _, a := range list {
			first, _ := slices.BinarySearchFunc(list, a.ready, func(s stay, at int64) int { return int(min(max(s.claim.start-at, -1), 1)) })
			for _, b := range list[first:] {
				if b.claim.start >= a.claim.start {
					break
				}
				if b.claim.end < a.claim.start && goesFirst(a, b) {
					t.Errorf("queue %s: %s came out before %s", queue, b.claim.job.ID, a.claim.job.ID)
				}
			}
		}
		for _, w := range r.windows {
			first, _ := slices.BinarySearchFunc(list, w.start, func(s stay, at int64) int { return int(min(max(s.claim.start-at, -1), 1)) })
			for _, s := range list[first:] {
				if s.claim.start > w.end {
					break
				}
				if queue == pausedQueue && s.claim.end < w.end {
					t.Errorf("%s came out during a pause", s.claim.job.ID)
				}
			}
		}
	}
}

func pickAny[T any](list ...T) T {
	return list[rand.IntN(len(list))] //nolint:gosec // Any of them will do.
}
