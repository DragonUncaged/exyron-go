package exyron

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"runtime/debug"
	"sync"
	"time"

	"github.com/DragonUncaged/exyron-go/internal/engine"
)

var errGoexit = errors.New("the handler ended its goroutine with runtime.Goexit, as FailNow of a test does")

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
	rules     engine.Run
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
func rulesOf(job *Job) engine.Run {
	return engine.Run{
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

// claimJobs takes jobs from the store while there are free slots, until the session stops.
func (q *workQueue) claimJobs() {
	s := q.session
	var idle, retry pauses
	for {
		limit := q.waitForSlots()
		if limit == 0 {
			return
		}
		name, claims, err := q.claimSome(limit)
		switch {
		case err != nil && (s.breakOff(err) || s.stopping()):
			return // breakOff keeps the error, or the end of the session caused it.
		case err != nil:
			s.emit(StoreFailed{Call: name, Queue: q.name, Err: err})
			if !s.asking.sleep(retry.next()) {
				return
			}
			continue
		case len(claims) > 0:
			q.accept(claims)
			idle = pauses{}
		case s.waiter == nil:
			q.rest(min(idle.next(), time.Second))
		}
		retry = pauses{}
	}
}

// claimSome claims jobs once and also returns the name of the method. If the store can wait
// for jobs, no jobs and no error mean that it is time to look at the queue again.
func (q *workQueue) claimSome(limit int) (name string, claims []Claim, err error) {
	s := q.session
	if s.waiter == nil {
		err = s.claims.call(func(ctx context.Context) error {
			claims, err = s.store.Claim(ctx, q.name, limit)
			return err
		})
		return "Claim", claims, err
	}
	err = s.asking.call(func(ctx context.Context) error {
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()
		q.mu.Lock()
		q.interrupt = cancel
		if q.paused || q.left >= q.slots {
			cancel()
		}
		q.mu.Unlock()
		claims, err = s.waiter.ClaimWait(ctx, q.name, limit)
		if err != nil && ctx.Err() != nil && !unusable(err) {
			return nil // No job came until the time limit, an interrupt or a stop.
		}
		if err == nil && len(claims) == 0 {
			q.rest(pauseEvery) // It has to wait or to fail. Do not ask it all the time.
		}
		return err
	})
	return "ClaimWait", claims, err
}

// rest waits for a while, or until there is a reason to look at the queue.
func (q *workQueue) rest(d time.Duration) {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-q.look:
	case <-q.session.asking.Done():
	}
}

// waitForSlots waits until jobs may be claimed and returns how many, or 0 when the session
// stops.
func (q *workQueue) waitForSlots() int {
	var blockedSince time.Time
	reported := false
	for {
		q.mu.Lock()
		free, left, paused := q.slots-q.busy, q.left, q.paused
		q.mu.Unlock()
		if q.session.stopping() {
			return 0
		}
		wait := time.Hour
		switch blocked := left >= q.slots; {
		case !blocked && reported:
			q.session.emit(QueueUnblocked{Queue: q.name})
			reported = false
			continue
		case !blocked:
			blockedSince = time.Time{}
			if free > 0 && !paused {
				return free
			}
		case blockedSince.IsZero():
			blockedSince = time.Now()
			wait = blockedFor
		case !reported:
			wait = blockedFor - time.Since(blockedSince)
			if wait <= 0 {
				q.session.emit(QueueBlocked{Queue: q.name, Handlers: left})
				reported = true
				continue
			}
		}
		q.rest(wait)
	}
}

// accept takes over claimed jobs.
func (q *workQueue) accept(claims []Claim) {
	list := make([]*attempt, len(claims))
	for i, claim := range claims {
		list[i] = newAttempt(q, claim)
	}
	if !q.hold(list, nil) {
		q.handBack(list, false)
		return
	}
	for _, a := range list {
		q.offer(a)
	}
}

// follow takes over the job that was claimed with the completion of another one, and gets its slot.
// It never waits, and leaves nothing to do for the goroutine of the slot, which can end in OnEvent.
func (q *workQueue) follow(completed *attempt, claim Claim) {
	next := newAttempt(q, claim)
	if !q.hold([]*attempt{next}, completed) {
		q.session.spawn(func() { q.handBack([]*attempt{next}, false) })
		return
	}
	select {
	case q.ready <- next:
	default: // It is full of jobs that were taken back before their turn.
		q.session.spawn(func() { q.offer(next) })
	}
}

// hold makes claimed jobs count as held, so that they are confirmed from here on. If they are for
// the slot of a job that was completed, that one ends in the same step: a stop must not find the
// queue idle in between. It returns false if the jobs have to go back.
func (q *workQueue) hold(list []*attempt, completed *attempt) bool {
	var replaced []*attempt
	q.mu.Lock()
	if completed != nil {
		q.drop(completed) // first, because the next job can have the same id
	}
	refused := !q.open()
	for _, a := range list {
		if refused {
			a.state = ending
		}
		if old := q.held[a.ID]; old != nil {
			replaced = append(replaced, old)
		}
		q.held[a.ID] = a
		q.busy++
	}
	q.mu.Unlock()
	for _, old := range replaced {
		q.lose(old) // The store hands a job out again only after the claim before has ended.
	}
	return !refused
}

// open reports whether claimed jobs may start. q.mu must be held.
func (q *workQueue) open() bool { return !q.paused && !q.closed && q.left < q.slots }

// offer gives a job to the goroutines of the slots.
func (q *workQueue) offer(a *attempt) {
	select {
	case q.ready <- a:
	case <-q.session.asking.Done(): // The stop gives it back.
	}
}

// runJobs is the goroutine of a slot. If left is not nil, it takes the slot over from one that
// was left behind, and first settles that job's outcome before taking another job.
func (q *workQueue) runJobs(left *attempt, cause error) {
	const (
		goexit = iota
		stopped
		leftBehind
	)
	end := goexit
	defer func() {
		switch end {
		case goexit:
			go q.runJobs(nil, nil)
		case stopped:
			q.session.update(func() { q.session.live-- })
		case leftBehind: // Another goroutine has the slot and is counted in place of this one.
		}
	}()
	if left != nil {
		q.conclude(left, nil, nil, cause)
	}
	for {
		select {
		case <-q.session.asking.Done():
			end = stopped
			return
		case a := <-q.ready:
			q.run(a, func() { end = leftBehind })
			if end == leftBehind {
				return
			}
		}
	}
}

// run runs one job. It calls leftBehind if the slot went to another goroutine meanwhile.
func (q *workQueue) run(a *attempt, leftBehind func()) {
	handler := q.session.handlers[a.Name]
	if handler == nil {
		if q.take(a, waiting) {
			// The text is the one of the Node version.
			q.conclude(a, nil, Permanent(fmt.Errorf("No handler registered for job %q", a.Name)), nil) //nolint:staticcheck // see above
		}
		return
	}
	ctx, cancel := context.WithCancelCause(q.values)
	defer cancel(nil)
	if a.timeout != 0 {
		var stop context.CancelFunc
		ctx, stop = context.WithDeadlineCause(ctx, time.Now().Add(a.timeout), ErrJobTimeout)
		defer stop()
	}
	if !q.begin(a, cancel) {
		return
	}

	var result json.RawMessage
	err := errGoexit // unless the handler returns or panics
	unwatch := func() bool { return true }
	defer func() { // also after runtime.Goexit
		unwatch()
		cause := context.Cause(ctx)
		if !q.take(a, running) {
			q.returnedLate()
			leftBehind()
			return
		}
		q.conclude(a, result, err, cause)
	}()
	q.session.emit(JobStarted{a.JobInfo})
	// Not before, so that the event for the end does not overtake the one for the start.
	unwatch = context.AfterFunc(ctx, func() { q.leave(a, context.Cause(ctx)) }) //nolint:contextcheck // ctx is over
	result, err = protect(ctx, handler, a.job)
}

// protect calls a handler, unless ctx is over, and turns a panic into an error.
func protect(ctx context.Context, handler Handler, job *Job) (result json.RawMessage, err error) {
	defer func() {
		if value := recover(); value != nil {
			result, err = nil, &PanicError{Value: value, Stack: debug.Stack()}
		}
	}()
	if ctx.Err() != nil {
		return nil, context.Cause(ctx)
	}
	return handler(ctx, job)
}

// leave is called when the context of a running job has ended. The slot does not wait for the
// handler: this goroutine takes it over.
func (q *workQueue) leave(a *attempt, cause error) {
	if errors.Is(cause, ErrShutdown) {
		return // The stop takes the job, after some time for the handler.
	}
	if q.takeLeft(a) {
		q.runJobs(a, cause)
	}
}

// conclude decides what becomes of a job whose run is over, and stores it. The caller has set
// its state to ending. cause is why its context ended, if it did.
func (q *workQueue) conclude(a *attempt, result json.RawMessage, err, cause error) {
	switch {
	case errors.Is(cause, ErrClaimLost):
		q.finish(a)
		q.session.emit(JobClaimLost{a.JobInfo})
		return
	case errors.Is(cause, ErrJobTimeout):
		result, err = nil, ErrJobTimeout
	case errors.Is(cause, ErrShutdown) && err != nil && !decidesItself(err):
		q.handBack([]*attempt{a}, true)
		return
	}
	q.session.emit(q.settle(a, result, err))
}

// decidesItself reports whether an error comes from Permanent or RetryAfter.
func decidesItself(err error) (yes bool) {
	defer func() { _ = recover() }() // The methods of err can panic, see decide.
	if _, permanent := errors.AsType[*engine.PermanentError](err); permanent {
		return true
	}
	_, retry := errors.AsType[*engine.RetryError](err)
	return retry
}

// settle stores the outcome of a run and returns the event that tells about it.
func (q *workQueue) settle(a *attempt, result json.RawMessage, err error) Event {
	defer q.finish(a)
	s := q.session
	if err == nil {
		if err = CheckResult(result); err == nil {
			var next *Claim
			if next, err = q.complete(a, result); next != nil {
				q.follow(a, *next)
			}
			if !errors.Is(err, ErrInvalidJob) {
				return q.outcome(a, JobCompleted{a.JobInfo}, err)
			}
		}
		err = fmt.Errorf("the handler returned a result that cannot be stored: %w", err)
	}

	failure := failureAfter(a.rules, err)
	var event Event = JobDead{a.JobInfo, err}
	if failure.Status == StatusPending {
		event = JobRetried{a.JobInfo, failure.Delay, err}
	}
	return q.outcome(a, event, s.insist("Fail", q.name, q.unlessStored(a, func(ctx context.Context) error {
		return s.store.Fail(ctx, a.claim, failure)
	})))
}

// complete stores the result of a job. If it can, it also claims the next job for the same slot. It
// does so only with the first try: when that one failed, it may have claimed a job already.
func (q *workQueue) complete(a *attempt, result json.RawMessage) (next *Claim, err error) {
	s := q.session
	chain := s.chainer != nil && q.mayClaim()
	err = s.insist("Complete", q.name, q.unlessStored(a, func(ctx context.Context) (err error) {
		if !chain {
			return s.store.Complete(ctx, a.claim, result)
		}
		chain = false
		next, err = s.chainer.CompleteAndClaim(ctx, a.claim, result, q.name)
		return err
	}))
	return next, err
}

// mayClaim reports whether a job that is claimed now could start.
func (q *workQueue) mayClaim() bool {
	if q.session.stopping() || q.session.isBroken() {
		return false
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.open()
}

// failureAfter asks the engine what becomes of a job after a run that failed with err, and returns
// it as a store is told. [FailureAfter] is the same for programs that have no Worker.
func failureAfter(rules engine.Run, err error) Failure {
	decision := decide(rules, err)
	failure := Failure{Status: StatusDead}
	if decision.Outcome == engine.Retry {
		failure = Failure{Status: StatusPending, Delay: decision.Delay}
	}
	if decision.Reason != nil {
		failure.Err = decision.Reason
	}
	return failure
}

// decide asks the engine. The methods of an error can panic, for example those of a nil
// pointer, so the reason is replaced by its text before a store sees it.
func decide(rules engine.Run, err error) (decision engine.Decision) {
	defer func() {
		if value := recover(); value != nil {
			decision = engine.Decide(rules, errors.New(panicText(value)), rand.Float64)
		}
	}()
	decision = engine.Decide(rules, err, rand.Float64)
	if decision.Reason != nil {
		decision.Reason = errors.New(decision.Reason.Error())
	}
	return decision
}

// outcome returns the event for what the store said.
func (q *workQueue) outcome(a *attempt, stored Event, err error) Event {
	switch {
	case err == nil:
		return stored
	case errors.Is(err, ErrClaimLost):
		return JobClaimLost{a.JobInfo}
	default:
		q.session.stranded(1, err)
		return OutcomeNotStored{a.JobInfo, err}
	}
}

// unlessStored wraps a call that ends the claim of a job. When an earlier try failed, that one
// can have ended the claim, and only the record tells.
func (q *workQueue) unlessStored(a *attempt, end func(context.Context) error) func(context.Context, bool) error {
	return func(ctx context.Context, unsure bool) error {
		err := end(ctx)
		if !unsure || !errors.Is(err, ErrClaimLost) {
			return err
		}
		job, readErr := q.session.store.Job(ctx, a.ID)
		switch {
		case errors.Is(readErr, ErrJobNotFound):
			return err
		case readErr != nil:
			return fmt.Errorf("Job while checking whether the outcome was stored: %w", readErr)
		case job.Status != StatusActive && job.StartedAt.Equal(a.startedAt):
			return nil // Giving a job back or claiming it again would have changed StartedAt.
		default:
			return err
		}
	}
}

// handBack gives jobs back to the queue. started says that their runs count as attempts.
func (q *workQueue) handBack(list []*attempt, started bool) {
	for _, e := range q.release(list, started) {
		q.session.emit(e)
	}
}

// release does the work of handBack and returns the events that tell about it.
func (q *workQueue) release(list []*attempt, started bool) []Event {
	defer func() {
		for _, a := range list {
			q.finish(a)
		}
	}()
	s := q.session
	claims := claimsOf(list)
	back := make(map[string]bool, len(list))
	err := s.insist("Release", q.name, func(ctx context.Context, unsure bool) error {
		released, err := s.store.Release(ctx, claims, started)
		if err != nil {
			return err
		}
		for _, a := range list {
			back[a.ID] = unsure // An earlier try can have given it back.
		}
		for _, id := range released {
			back[id] = true
		}
		return nil
	})
	var events []Event
	returned := 0
	for _, a := range list {
		var event Event = JobReturned{a.JobInfo}
		switch {
		case err != nil:
			event = OutcomeNotStored{a.JobInfo, err}
		case !back[a.ID]:
			event = JobClaimLost{a.JobInfo}
		default:
			returned++
		}
		if started {
			events = append(events, event)
		}
	}
	if err != nil {
		s.stranded(len(list), err)
	}
	s.returned(returned)
	return events
}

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
