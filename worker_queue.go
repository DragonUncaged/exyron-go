package exyron

import (
	"context"
	"sync"
	"time"

	"github.com/DragonUncaged/exyron-go/internal/nextrun"
)

// workQueue is one queue of a session, with its slots.
//
// Each slot has a goroutine that runs one job after the other. While there are jobs, each comes with
// the completion of the one before it, if the store can do that. claimJobs gets those for the slots
// that are free. When a handler goes on after the end of its context, its goroutine is left behind
// with it, and another one takes the slot.
type workQueue struct {
	session *session
	name    string
	values  context.Context // the parent of the handlers' contexts, which tells them the queue
	slots   int
	ready   chan *attempt // claimed jobs, for the goroutines of the slots
	look    chan struct{} // tells claimJobs to look again

	mu        sync.Mutex
	held      map[string]*attempt // the last claim for each id
	busy      int                 // slots whose job has not ended
	left      int                 // handlers that were left behind
	paused    bool
	closed    bool               // by a stop
	interrupt context.CancelFunc // ends a ClaimWait
}

type attemptState int

const (
	waiting attemptState = iota // for its goroutine
	running
	ending // whoever set this decides what becomes of the job
	ended
)

// attempt is a claimed job, from the claim until its outcome is stored.
type attempt struct {
	JobInfo
	queue     *workQueue
	claim     Claim
	key       Job  // what claim points to: only ID and Queue are set
	job       *Job // for the handler, which may change it
	rules     nextrun.Run
	timeout   time.Duration
	startedAt time.Time // as the store has it, which tells this claim from a later one

	state  attemptState            // guarded by queue.mu
	cancel context.CancelCauseFunc // guarded by queue.mu; set while the job is running
}

func newWorkQueue(s *session, name string, slots int) *workQueue {
	return &workQueue{
		session: s, name: name, slots: slots,
		values: context.WithValue(s.values, queueKey{}, name),
		ready:  make(chan *attempt, slots),
		look:   make(chan struct{}, 1),
		held:   map[string]*attempt{},
	}
}

func newAttempt(q *workQueue, claim Claim) *attempt {
	job := claim.Job
	a := &attempt{
		JobInfo:   JobInfo{ID: job.ID, Queue: q.name, Name: job.Name, Attempt: job.Attempt},
		queue:     q,
		key:       Job{ID: job.ID, Queue: job.Queue},
		job:       job,
		rules:     rulesOf(job),
		timeout:   job.Timeout,
		startedAt: job.StartedAt,
	}
	a.claim = Claim{Job: &a.key, Token: claim.Token}
	return a
}

// rulesOf returns the fields of a job that decide what happens after a run. They are copies, so
// that a handler which changes its job does not change them.
func rulesOf(job *Job) nextrun.Run {
	return nextrun.Run{
		Attempt: job.Attempt, MaxAttempts: job.MaxAttempts, Backoff: string(job.Backoff),
		BackoffBase: clone(job.BackoffBase), BackoffCap: clone(job.BackoffCap), BackoffJitter: clone(job.BackoffJitter),
	}
}

func clone[T any](p *T) *T {
	if p == nil {
		return nil
	}
	return new(*p)
}

func claimsOf(list []*attempt) []Claim {
	claims := make([]Claim, len(list))
	for i, a := range list {
		claims[i] = a.claim
	}
	return claims
}

// wake lets claimJobs look again.
func (q *workQueue) wake() {
	select {
	case q.look <- struct{}{}:
	default:
	}
}

// open reports whether claimed jobs may start. q.mu must be held.
func (q *workQueue) open() bool { return !q.paused && !q.closed && q.left < q.slots }

// lose deals with the news that the store gave a job to somebody else.
func (q *workQueue) lose(a *attempt) {
	q.mu.Lock()
	state, cancel := a.state, a.cancel
	if state == waiting {
		a.state = ending
	}
	q.mu.Unlock()
	switch state {
	case waiting:
		q.finish(a)
	case running:
		cancel(ErrClaimLost)
	case ending, ended: // The call that stores the outcome finds out by itself.
	}
}

// begin marks a job as running, unless it was given back meanwhile.
func (q *workQueue) begin(a *attempt, cancel context.CancelCauseFunc) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	if a.state != waiting {
		return false
	}
	a.state, a.cancel = running, cancel
	return true
}

// take gives the caller the right and the duty to end a job, if it still is in this state.
func (q *workQueue) take(a *attempt, state attemptState) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	if a.state != state {
		return false
	}
	a.state = ending
	return true
}

// takeLeft takes a running job without its handler.
func (q *workQueue) takeLeft(a *attempt) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	if a.state != running {
		return false
	}
	a.state = ending
	q.left++
	if q.left >= q.slots && q.interrupt != nil {
		q.interrupt() // See waitForSlots.
	}
	return true
}

// returnedLate counts a handler that was left behind and has returned.
func (q *workQueue) returnedLate() {
	q.mu.Lock()
	q.left--
	q.mu.Unlock()
	q.wake()
	q.session.notify()
}

// finish ends the worker's part in a job and frees its slot.
func (q *workQueue) finish(a *attempt) {
	q.mu.Lock()
	freed := q.drop(a)
	q.mu.Unlock()
	if freed {
		q.wake()
		q.session.notify()
	}
}

// drop does the work of finish, and returns false if that was done before. q.mu must be held.
func (q *workQueue) drop(a *attempt) bool {
	if a.state == ended {
		return false
	}
	a.state = ended
	q.busy--
	if q.held[a.ID] == a {
		delete(q.held, a.ID)
	}
	return true
}

// takeWaiting takes all jobs that have not started. q.mu must be held.
func (q *workQueue) takeWaiting() (list []*attempt) {
	for _, a := range q.held {
		if a.state == waiting {
			a.state = ending
			list = append(list, a)
		}
	}
	return list
}

// close lets no more jobs start and returns those that have not. The caller gives them back.
func (q *workQueue) close() []*attempt {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.closed = true
	return q.takeWaiting()
}

// cancelRunning ends the contexts of the running jobs and returns how many there are.
func (q *workQueue) cancelRunning() (n int) {
	q.mu.Lock()
	defer q.mu.Unlock()
	for _, a := range q.held {
		if a.state == running {
			a.cancel(ErrShutdown)
			n++
		}
	}
	return n
}

// takeRunning takes the jobs whose handlers still have not returned.
func (q *workQueue) takeRunning() (list []*attempt) {
	q.mu.Lock()
	defer q.mu.Unlock()
	for _, a := range q.held {
		if a.state == running {
			a.state = ending
			q.left++
			list = append(list, a)
		}
	}
	return list
}

// appendHeld adds the jobs whose claims have to be confirmed.
func (q *workQueue) appendHeld(list []*attempt) []*attempt {
	q.mu.Lock()
	defer q.mu.Unlock()
	for _, a := range q.held {
		list = append(list, a)
	}
	return list
}

func (q *workQueue) unfinished() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.busy
}

func (q *workQueue) anyRunning() bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	for _, a := range q.held {
		if a.state == running {
			return true
		}
	}
	return false
}

func (q *workQueue) leftBehind() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.left
}

// recoverJobs puts jobs back whose program is gone.
func (q *workQueue) recoverJobs() {
	s := q.session
	s.repeat("Recover", q.name, func(ctx context.Context) (time.Duration, error) {
		ids, err := s.store.Recover(ctx, q.name, recoverAfter)
		if err == nil && len(ids) > 0 {
			s.emit(JobsRecovered{Queue: q.name, IDs: ids})
			q.wake()
		}
		return recoverEvery, err
	})
}

// watchPause asks the store whether the queue is paused.
func (q *workQueue) watchPause() {
	s := q.session
	s.repeat("Paused", q.name, func(ctx context.Context) (time.Duration, error) {
		paused, err := s.pauser.Paused(ctx, q.name)
		if err != nil {
			return 0, err
		}
		q.setPaused(paused)
		return pauseEvery, nil
	})
}

// setPaused acts on a pause or on its end. Running jobs go on.
func (q *workQueue) setPaused(paused bool) {
	q.mu.Lock()
	if q.paused == paused {
		q.mu.Unlock()
		return
	}
	q.paused = paused
	var list []*attempt
	if paused {
		list = q.takeWaiting()
		if q.interrupt != nil {
			q.interrupt()
		}
	}
	q.mu.Unlock()
	if !paused {
		q.wake()
		q.session.emit(QueueResumed{Queue: q.name})
		return
	}
	if len(list) > 0 {
		defer q.handBack(list, false)
	}
	q.session.emit(QueuePaused{Queue: q.name})
}
