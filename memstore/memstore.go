// Package memstore keeps jobs in the memory of one program. It is for tests, and it is
// the reference for how a store behaves: it follows spec/FORMAT.md in everything that
// can be seen from outside, and where stores may differ it does what Redis does.
//
// Nothing outlives the program. A [Store] never forgets a job, finished ones included,
// so its memory grows until it is closed.
package memstore

import (
	"container/heap"
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"sync"
	"time"

	exyron "github.com/DragonUncaged/exyron-go"
	"github.com/DragonUncaged/exyron-go/internal/fault"
)

var (
	_ exyron.Storage         = (*Store)(nil)
	_ exyron.Pauser          = (*Store)(nil)
	_ exyron.Waiter          = (*Store)(nil)
	_ exyron.JobWaiter       = (*Store)(nil)
	_ exyron.CompleteClaimer = (*Store)(nil)
)

// Store is an [exyron.Storage] in memory. It is also an [exyron.Pauser], an [exyron.Waiter], an
// [exyron.CompleteClaimer] and an [exyron.JobWaiter]. Make one with [New]. It starts no goroutine
// and no timer.
//
// Jobs leave a queue in the order in which they arrived, whatever their CreatedAt. Enqueue
// adds all jobs of a call or none.
type Store struct {
	done    chan struct{} // closed by Close
	tokenID string

	mu      sync.Mutex
	jobs    map[string]*record // by id; nil once the store is closed
	queues  map[string]*queue
	delayed records // jobs of all queues that wait for their RunAt
	last    uint64  // the last number that was given to a place or a token
}

// record is a stored job. While it is pending or scheduled it is in one of the two kinds of
// heap, and while it is active it is in the active jobs of its queue.
type record struct {
	job       exyron.Job
	place     uint64        // orders jobs of one priority, or of one RunAt while it is delayed
	token     string        // of the last claim; empty after a job was put back
	confirmed time.Time     // when the claim was made or last confirmed
	ended     chan struct{} // closed when the job ends; nil while nobody waits for that
}

type queue struct {
	waiting records
	active  map[*record]struct{}
	paused  bool
	// parked holds a channel for each call of ClaimWait that waits, the longest one first.
	parked []chan struct{}
}

// New returns an empty store.
func New() *Store {
	return &Store{
		done:    make(chan struct{}),
		tokenID: rand.Text(),
		jobs:    map[string]*record{},
		queues:  map[string]*queue{},
		delayed: records{before: dueFirst},
	}
}

// begin starts a call. Unless it returns an error, the caller has to unlock s.mu.
func (s *Store) begin(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	if err := ctx.Err(); err != nil {
		s.mu.Unlock()
		return err
	}
	if s.jobs == nil {
		s.mu.Unlock()
		return exyron.ErrStoreClosed
	}
	return nil
}

// Close implements [exyron.Storage]. It lets go of all jobs.
func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.jobs != nil {
		s.jobs, s.queues, s.delayed = nil, nil, records{}
		close(s.done)
	}
	return nil
}

// Enqueue implements [exyron.Enqueuer]. After an error, none of the jobs was added.
func (s *Store) Enqueue(ctx context.Context, jobs ...*exyron.Job) error {
	type addition struct {
		*record
		runAt time.Time
	}
	added := make([]addition, 0, len(jobs))
	for _, job := range jobs {
		if err := job.Validate(); err != nil {
			return err
		}
		added = append(added, addition{record: &record{job: stored(job)}, runAt: job.RunAt})
	}
	if err := s.begin(ctx); err != nil {
		return err
	}
	defer s.mu.Unlock()

	for _, r := range added {
		if _, taken := s.jobs[r.job.ID]; taken {
			for _, prior := range added {
				if prior.record == r.record {
					break
				}
				delete(s.jobs, prior.job.ID)
			}
			return fault.New(exyron.ErrJobExists, "%q", r.job.ID)
		}
		s.jobs[r.job.ID] = r.record
	}
	now := time.Now()
	for _, r := range added {
		if r.runAt.After(now) {
			r.job.Status = exyron.StatusScheduled
			r.job.RunAt = toMillisUp(r.runAt)
			s.delay(r.record)
		} else {
			s.arrive(r.record)
		}
	}
	return nil
}

// Claim implements [exyron.Claimer].
func (s *Store) Claim(ctx context.Context, name string, limit int) ([]exyron.Claim, error) {
	if err := exyron.CheckQueue(name); err != nil {
		return nil, err
	}
	if err := s.begin(ctx); err != nil {
		return nil, err
	}
	defer s.mu.Unlock()
	if q := s.queues[name]; q != nil {
		return s.claim(q, limit), nil
	}
	return nil, nil
}

// ClaimWait implements [exyron.Waiter]. It sees a job as soon as it is ready.
func (s *Store) ClaimWait(ctx context.Context, name string, limit int) ([]exyron.Claim, error) {
	if err := exyron.CheckQueue(name); err != nil {
		return nil, err
	}
	if limit < 1 {
		if err := s.begin(ctx); err != nil {
			return nil, err
		}
		s.mu.Unlock()
		return nil, nil
	}
	var previous chan struct{}
	for {
		claims, ready, err := s.claimOrPark(ctx, name, limit, previous)
		if err != nil || len(claims) > 0 {
			return claims, err
		}
		select {
		case <-ready:
		case <-s.done:
		case <-ctx.Done():
		}
		previous = ready
	}
}

// claimOrPark claims jobs, or else returns a channel that is closed when it is worth trying
// again.
func (s *Store) claimOrPark(ctx context.Context, name string, limit int, previous chan struct{}) ([]exyron.Claim, chan struct{}, error) {
	if previous == nil {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		if q := s.queues[name]; previous != nil && q != nil {
			q.unpark(previous)
		}
		return nil, nil, err
	}
	if s.jobs == nil {
		return nil, nil, exyron.ErrStoreClosed
	}
	q := s.queue(name)
	if claims := s.claim(q, limit); len(claims) > 0 {
		q.wake() // There may be more jobs, and more calls that wait for them.
		return claims, nil, nil
	}
	ready := make(chan struct{})
	q.parked = append(q.parked, ready)
	return nil, ready, nil
}

// unpark takes back the channel of a call that gives up. If it was closed already, that
// call was the one to take a job, so another one has to.
func (q *queue) unpark(ready chan struct{}) {
	if i := slices.Index(q.parked, ready); i >= 0 {
		q.parked = slices.Delete(q.parked, i, i+1)
	} else {
		q.wake()
	}
}

// wake lets the longest waiting call of ClaimWait try again if there is a job for it.
func (q *queue) wake() {
	if len(q.parked) > 0 && q.waiting.Len() > 0 && !q.paused {
		close(q.parked[0])
		q.parked = slices.Delete(q.parked, 0, 1)
	}
}

func (s *Store) claim(q *queue, limit int) []exyron.Claim {
	n := min(limit, q.waiting.Len())
	if q.paused || n < 1 {
		return nil
	}
	claims := make([]exyron.Claim, n)
	now := time.Now()
	for i := range claims {
		r := heap.Pop(&q.waiting).(*record)
		r.job.Status = exyron.StatusActive
		r.job.StartedAt = toMillis(now)
		r.token = r.job.ID + ":" + s.tokenID + ":" + strconv.FormatUint(s.next(), 10)
		r.confirmed = now
		q.active[r] = struct{}{}
		claims[i] = exyron.Claim{Job: clone(&r.job), Token: r.token}
	}
	return claims
}

// Complete implements [exyron.Claimer].
func (s *Store) Complete(ctx context.Context, claim exyron.Claim, result json.RawMessage) error {
	if err := exyron.CheckResult(result); err != nil {
		return fmt.Errorf("job %q: %w", claim.Job.ID, err)
	}
	if err := s.begin(ctx); err != nil {
		return err
	}
	defer s.mu.Unlock()
	return s.complete(claim, result)
}

// CompleteAndClaim implements [exyron.CompleteClaimer].
func (s *Store) CompleteAndClaim(ctx context.Context, claim exyron.Claim, result json.RawMessage, name string) (*exyron.Claim, error) {
	if err := exyron.CheckQueue(name); err != nil {
		return nil, err
	}
	if err := exyron.CheckResult(result); err != nil {
		return nil, fmt.Errorf("job %q: %w", claim.Job.ID, err)
	}
	if err := s.begin(ctx); err != nil {
		return nil, err
	}
	defer s.mu.Unlock()
	if err := s.complete(claim, result); err != nil {
		return nil, err
	}
	if q := s.queues[name]; q != nil {
		if claims := s.claim(q, 1); len(claims) > 0 {
			return &claims[0], nil
		}
	}
	return nil, nil
}

// complete does the work of Complete. s.mu must be held.
func (s *Store) complete(claim exyron.Claim, result json.RawMessage) error {
	r := s.end(claim)
	if r == nil {
		return fault.New(exyron.ErrClaimLost, "%q", claim.Job.ID)
	}
	r.job.Status = exyron.StatusCompleted
	r.job.CompletedAt = toMillis(time.Now())
	if len(result) > 0 {
		r.job.Result = slices.Clone(result)
	}
	r.tellEnd()
	return nil
}

// Fail implements [exyron.Claimer].
func (s *Store) Fail(ctx context.Context, claim exyron.Claim, failure exyron.Failure) error {
	again := failure.Status == exyron.StatusPending
	if !again && failure.Status != exyron.StatusDead && failure.Status != exyron.StatusFailed {
		return fmt.Errorf("job %q cannot become %q after a run that failed", claim.Job.ID, failure.Status)
	}
	var reason *exyron.JobError
	if failure.Err != nil {
		// The conversion replaces each byte that is not UTF-8, as encoding/json does.
		reason = &exyron.JobError{Message: string([]rune(failure.Err.Error())), Retryable: again}
	}
	if err := s.begin(ctx); err != nil {
		return err
	}
	defer s.mu.Unlock()
	r := s.end(claim)
	if r == nil {
		return fault.New(exyron.ErrClaimLost, "%q", claim.Job.ID)
	}
	if reason != nil || !again {
		r.job.Error = reason
	}
	if !again {
		r.job.Status = failure.Status
		r.tellEnd()
		return nil
	}
	r.job.Attempt++
	r.job.Status = exyron.StatusPending
	if failure.Delay > 0 {
		delay := failure.Delay.Truncate(time.Millisecond)
		due := time.Now().Add(delay)
		if delay < failure.Delay {
			due = due.Add(time.Millisecond)
		}
		r.job.RunAt = toMillisUp(due)
		s.delay(r)
	} else {
		r.job.RunAt = time.Time{}
		s.arrive(r)
	}
	return nil
}

// Release implements [exyron.Claimer].
func (s *Store) Release(ctx context.Context, claims []exyron.Claim, countAttempt bool) ([]string, error) {
	if err := s.begin(ctx); err != nil {
		return nil, err
	}
	defer s.mu.Unlock()
	var released []string
	for _, claim := range claims {
		if s.named(claim) == nil {
			continue
		}
		r := s.end(claim)
		if countAttempt {
			r.job.Attempt++
		}
		s.putBack(r)
		released = append(released, r.job.ID)
	}
	return released, nil
}

// Confirm implements [exyron.Keeper].
func (s *Store) Confirm(ctx context.Context, claims []exyron.Claim) ([]string, error) {
	if err := s.begin(ctx); err != nil {
		return nil, err
	}
	defer s.mu.Unlock()
	var lost []string
	now := time.Now()
	for _, claim := range claims {
		if r := s.named(claim); r != nil {
			r.confirmed = now
		} else {
			lost = append(lost, claim.Job.ID)
		}
	}
	return lost, nil
}

// Recover implements [exyron.Keeper].
func (s *Store) Recover(ctx context.Context, name string, unconfirmedFor time.Duration) ([]string, error) {
	if err := exyron.CheckQueue(name); err != nil {
		return nil, err
	}
	if err := s.begin(ctx); err != nil {
		return nil, err
	}
	defer s.mu.Unlock()
	q := s.queues[name]
	if q == nil {
		return nil, nil
	}
	var recovered []string
	now := time.Now()
	for r := range q.active {
		if now.Sub(r.confirmed) >= unconfirmedFor {
			delete(q.active, r)
			s.putBack(r)
			recovered = append(recovered, r.job.ID)
		}
	}
	return recovered, nil
}

// Promote implements [exyron.Keeper].
func (s *Store) Promote(ctx context.Context, limit int) (int, time.Time, error) {
	if err := s.begin(ctx); err != nil {
		return 0, time.Time{}, err
	}
	defer s.mu.Unlock()
	promoted := 0
	now := time.Now()
	for s.delayed.Len() > 0 {
		next := s.delayed.list[0]
		if promoted >= limit || next.job.RunAt.After(now) {
			return promoted, next.job.RunAt, nil
		}
		heap.Pop(&s.delayed)
		s.arrive(next)
		promoted++
	}
	return promoted, time.Time{}, nil
}

// Job implements [exyron.Reader].
func (s *Store) Job(ctx context.Context, id string) (*exyron.Job, error) {
	if err := s.begin(ctx); err != nil {
		return nil, err
	}
	defer s.mu.Unlock()
	r := s.jobs[id]
	if r == nil {
		return nil, fault.New(exyron.ErrJobNotFound, "%q", id)
	}
	return clone(&r.job), nil
}

// JobWait implements [exyron.JobWaiter]. It sees the end of a job at once.
func (s *Store) JobWait(ctx context.Context, id string) (*exyron.Job, error) {
	for {
		job, end, err := s.jobOrEnd(ctx, id)
		if err != nil || job != nil {
			return job, err
		}
		select {
		case <-end:
		case <-s.done:
		case <-ctx.Done():
		}
	}
}

// jobOrEnd returns a job that has ended, or else a channel that is closed when it does.
func (s *Store) jobOrEnd(ctx context.Context, id string) (*exyron.Job, <-chan struct{}, error) {
	if err := s.begin(ctx); err != nil {
		return nil, nil, err
	}
	defer s.mu.Unlock()
	r := s.jobs[id]
	if r == nil {
		return nil, nil, fault.New(exyron.ErrJobNotFound, "%q", id)
	}
	if r.job.Status.Ended() {
		return clone(&r.job), nil, nil
	}
	if r.ended == nil {
		r.ended = make(chan struct{})
	}
	return nil, r.ended, nil
}

// tellEnd lets the calls of JobWait return that wait for this job.
func (r *record) tellEnd() {
	if r.ended != nil {
		close(r.ended)
		r.ended = nil
	}
}

// Pause implements [exyron.Pauser].
func (s *Store) Pause(ctx context.Context, name string) (bool, error) {
	if err := exyron.CheckQueue(name); err != nil {
		return false, err
	}
	if err := s.begin(ctx); err != nil {
		return false, err
	}
	defer s.mu.Unlock()
	q := s.queue(name)
	changed := !q.paused
	q.paused = true
	return changed, nil
}

// Resume implements [exyron.Pauser].
func (s *Store) Resume(ctx context.Context, name string) (bool, error) {
	if err := s.begin(ctx); err != nil {
		return false, err
	}
	defer s.mu.Unlock()
	q := s.queues[name]
	if q == nil || !q.paused {
		return false, nil
	}
	q.paused = false
	q.wake()
	return true, nil
}

// Paused implements [exyron.Pauser].
func (s *Store) Paused(ctx context.Context, name string) (bool, error) {
	if err := s.begin(ctx); err != nil {
		return false, err
	}
	defer s.mu.Unlock()
	q := s.queues[name]
	return q != nil && q.paused, nil
}

// queue returns the queue with this name, and makes it if there is none.
func (s *Store) queue(name string) *queue {
	q := s.queues[name]
	if q == nil {
		q = &queue{waiting: records{before: highestFirst}, active: map[*record]struct{}{}}
		s.queues[name] = q
	}
	return q
}

func (s *Store) next() uint64 {
	s.last++
	return s.last
}

// arrive puts a job behind those of its priority that wait in its queue.
func (s *Store) arrive(r *record) {
	r.place = s.next()
	s.wait(r)
}

// putBack undoes a claim: the job waits at the place it had.
func (s *Store) putBack(r *record) {
	r.token = ""
	r.job.StartedAt = time.Time{}
	s.wait(r)
}

func (s *Store) wait(r *record) {
	r.job.Status = exyron.StatusPending
	q := s.queue(r.job.Queue)
	heap.Push(&q.waiting, r)
	q.wake()
}

// delay lets a job wait for its RunAt: a new one as scheduled, another run as pending.
func (s *Store) delay(r *record) {
	r.place = s.next()
	heap.Push(&s.delayed, r)
}

// held returns the job of a claim, or nil if the caller no longer has it.
func (s *Store) held(claim exyron.Claim) *record {
	r := s.jobs[claim.Job.ID]
	if r == nil || r.job.Status != exyron.StatusActive || r.token != claim.Token {
		return nil
	}
	return r
}

// named is like held, and also returns nil for a claim that names another queue than the one its
// job is in. Confirm and Release go by it. Complete and Fail do not use the queue of a claim.
func (s *Store) named(claim exyron.Claim) *record {
	r := s.held(claim)
	if r == nil || r.job.Queue != claim.Job.Queue {
		return nil
	}
	return r
}

// end is like held, and takes the job out of the active ones.
func (s *Store) end(claim exyron.Claim) *record {
	r := s.held(claim)
	if r != nil {
		delete(s.queues[r.job.Queue].active, r)
	}
	return r
}

// records is a heap of jobs, see container/heap. The first one is the next to leave.
type records struct {
	list   []*record
	before func(a, b *record) bool
}

func highestFirst(a, b *record) bool {
	if a.job.Priority != b.job.Priority {
		return a.job.Priority > b.job.Priority
	}
	return a.place < b.place
}

func dueFirst(a, b *record) bool {
	if !a.job.RunAt.Equal(b.job.RunAt) {
		return a.job.RunAt.Before(b.job.RunAt)
	}
	return a.place < b.place
}

func (h *records) Len() int           { return len(h.list) }
func (h *records) Less(i, j int) bool { return h.before(h.list[i], h.list[j]) }
func (h *records) Swap(i, j int)      { h.list[i], h.list[j] = h.list[j], h.list[i] }
func (h *records) Push(r any)         { h.list = append(h.list, r.(*record)) }

func (h *records) Pop() any {
	last := len(h.list) - 1
	r := h.list[last]
	h.list[last] = nil
	h.list = h.list[:last]
	return r
}
