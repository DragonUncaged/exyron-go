package exyron

import (
	"context"
	"errors"
	"log/slog"
	"math"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"
)

const (
	// These belong to the storage format: every program that shares a queue uses them.
	confirmEvery = 20 * time.Second
	recoverEvery = 30 * time.Second
	recoverAfter = 60 * time.Second

	promoteEvery = time.Second // or sooner, if the store says that a job is due
	promoteLimit = 500         // jobs for each call
	pauseEvery   = time.Second

	callLimit    = 10 * time.Second // for one call of the store
	outcomeLimit = 60 * time.Second // for all tries to store one outcome
	blockedFor   = time.Second      // before it is reported

	// How long a stop waits, after ShutdownTimeout: for handlers to notice that their context
	// ended, for the store to take their jobs back, and for calls to notice that nobody waits
	// for them any more.
	handlerGrace = time.Second
	storeGrace   = 3 * time.Second
	callGrace    = 500 * time.Millisecond
)

// session is one run of a worker, with everything that lasts only as long as that.
type session struct {
	store    Storage
	pauser   Pauser          // nil if the store has none
	waiter   Waiter          // nil if the store has none
	chainer  CompleteClaimer // nil if the store has none
	handlers map[string]Handler
	onEvent  func(Event)
	queues   []*workQueue

	// values is where all contexts here come from. It never ends.
	values context.Context
	// asking is for calls that a stop cuts short, claims for Claim, which may bring jobs and so
	// gets a little longer, and calls for all that has to be done before the end.
	asking, claims, calls          context.Context
	endAsking, endClaims, endCalls context.CancelFunc

	broken  chan struct{} // closed when the store cannot be used any more
	changed chan struct{} // tells stop to look again
	over    atomic.Bool   // no more events

	mu       sync.Mutex
	live     int           // goroutines, without those that only wait for a handler to return
	claimers int           // goroutines that may still bring jobs
	cause    error         // why broken is closed
	result   ShutdownError // what happened since the stop began
	failure  error         // the first one that stranded a job since then
}

func newSession(ctx context.Context, w *Worker) *session {
	s := &session{
		store:    w.store,
		handlers: w.handlers,
		onEvent:  w.config.OnEvent,
		values:   context.WithoutCancel(ctx),
		broken:   make(chan struct{}),
		changed:  make(chan struct{}, 1),
	}
	s.pauser, _ = w.store.(Pauser)
	s.waiter, _ = w.store.(Waiter)
	s.chainer, _ = w.store.(CompleteClaimer)
	s.asking, s.endAsking = context.WithCancel(s.values)
	s.claims, s.endClaims = context.WithCancel(s.values)
	s.calls, s.endCalls = context.WithCancel(s.values)
	for _, name := range w.config.queueNames() {
		s.queues = append(s.queues, newWorkQueue(s, name, w.config.Queues[name]))
	}
	return s
}

func (s *session) start() {
	s.claimers = len(s.queues)
	s.spawn(s.confirmJobs)
	s.spawn(s.promoteJobs)
	for _, q := range s.queues {
		s.spawn(q.recoverJobs)
		if s.pauser != nil {
			s.spawn(q.watchPause)
		}
		s.spawn(func() {
			q.claimJobs()
			s.update(func() { s.claimers-- })
		})
		for range q.slots {
			s.update(func() { s.live++ })
			go q.runJobs(nil, nil)
		}
	}
}

// spawn runs f in a goroutine. If runtime.Goexit ends that, for example in OnEvent, f starts
// again in another one after a pause.
func (s *session) spawn(f func()) {
	s.update(func() { s.live++ })
	go func() {
		returned := false
		defer func() {
			if !returned {
				s.spawn(func() {
					sleep(s.calls, time.Second)
					f()
				})
			}
			s.update(func() { s.live-- })
		}()
		f()
		returned = true
	}()
}

// update changes what mu guards, and lets a stop look at it.
func (s *session) update(change func()) {
	s.mu.Lock()
	change()
	s.mu.Unlock()
	s.notify()
}

func (s *session) notify() {
	select {
	case s.changed <- struct{}{}:
	default:
	}
}

func (s *session) stopping() bool { return s.asking.Err() != nil }

// unusable reports whether an error says that the store cannot be used any more.
func unusable(err error) bool {
	return errors.Is(err, ErrFormatMismatch) || errors.Is(err, ErrStoreClosed)
}

// isBroken reports whether breakOff has ended the session.
func (s *session) isBroken() bool {
	select {
	case <-s.broken:
		return true
	default:
		return false
	}
}

// breakOff ends the session if the store cannot be used any more, and reports whether it did.
func (s *session) breakOff(err error) bool {
	if !unusable(err) {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.cause == nil {
		s.cause = err
		close(s.broken)
	}
	return true
}

// emit tells the user about an event. No lock may be held.
func (s *session) emit(e Event) {
	if s.onEvent == nil || s.over.Load() {
		return
	}
	defer func() {
		if value := recover(); value != nil {
			slog.Error("exyron: OnEvent panicked", "panic", panicText(value), "stack", string(debug.Stack()))
		}
	}()
	s.onEvent(e)
}

// call gives one call of the store its time limit.
func (s *session) call(ctx context.Context, f func(context.Context) error) error {
	ctx, cancel := context.WithTimeout(ctx, callLimit)
	defer cancel()
	return f(ctx)
}

// insist repeats a call that ends claims until the store answers, for a limited time. unsure
// says that an earlier try failed, so that it may have taken effect.
func (s *session) insist(name, queue string, f func(ctx context.Context, unsure bool) error) error {
	giveUp := time.Now().Add(outcomeLimit)
	var retry pauses
	for unsure := false; ; unsure = true {
		err := s.call(s.calls, func(ctx context.Context) error { return f(ctx, unsure) })
		if err == nil || errors.Is(err, ErrClaimLost) || errors.Is(err, ErrInvalidJob) {
			return err
		}
		if s.breakOff(err) {
			return err
		}
		s.emit(StoreFailed{Call: name, Queue: queue, Err: err})
		pause := retry.next()
		if time.Until(giveUp) < pause || !sleep(s.calls, pause) {
			return err
		}
	}
}

// repeat calls step again and again until the session stops. step returns how long to wait
// before the next time.
func (s *session) repeat(name, queue string, step func(context.Context) (time.Duration, error)) {
	var retry pauses
	for {
		var wait time.Duration
		err := s.call(s.asking, func(ctx context.Context) (err error) {
			wait, err = step(ctx)
			return err
		})
		switch {
		case s.stopping(), err != nil && s.breakOff(err):
			return // breakOff keeps the error, or the end of the session caused it.
		case err != nil:
			s.emit(StoreFailed{Call: name, Queue: queue, Err: err})
			wait = retry.next()
		default:
			retry = pauses{}
		}
		if !sleep(s.asking, wait) {
			return
		}
	}
}

// promoteJobs moves the jobs that are due. It sleeps until the next one is, but not for long,
// because another program can add one that is due sooner.
func (s *session) promoteJobs() {
	s.repeat("Promote", "", func(ctx context.Context) (time.Duration, error) {
		promoted, next, err := s.store.Promote(ctx, promoteLimit)
		if err != nil {
			return 0, err
		}
		if promoted > 0 {
			for _, q := range s.queues {
				q.wake()
			}
		}
		if promoted == promoteLimit {
			return 0, nil
		}
		if next.IsZero() {
			return promoteEvery, nil
		}
		wait := time.Until(next)
		switch {
		case wait > 0: // Jobs that are due one shortly after the other are moved together.
			return min(max(wait, promoteEvery/50), promoteEvery), nil
		case promoted > 0:
			return 0, nil // There are more.
		default:
			return promoteEvery, nil // The clock of the store is behind.
		}
	})
}

// confirmJobs tells the store that this program is alive and has its jobs, until the last one
// has ended.
func (s *session) confirmJobs() {
	var retry pauses
	for wait := confirmEvery; sleep(s.calls, wait); {
		began := time.Now()
		err := s.call(s.calls, s.confirm)
		switch {
		case s.calls.Err() != nil, err != nil && errors.Is(err, ErrStoreClosed) && s.breakOff(err):
			return // breakOff keeps the error, or the end of the session caused it.
		case err != nil:
			s.emit(StoreFailed{Call: "Confirm", Err: err})
			wait = retry.next()
		default:
			retry = pauses{}
			wait = confirmEvery - time.Since(began)
		}
	}
}

func (s *session) confirm(ctx context.Context) error {
	var held []*attempt
	for _, q := range s.queues {
		held = q.appendHeld(held)
	}
	if len(held) == 0 {
		return nil
	}
	lost, err := s.store.Confirm(ctx, claimsOf(held))
	if err != nil || len(lost) == 0 {
		return err
	}
	ids := make(map[string]bool, len(lost))
	for _, id := range lost {
		ids[id] = true
	}
	for _, a := range held {
		if ids[a.key.ID] {
			a.queue.lose(a)
		}
	}
	return nil
}

// stop ends the session. ctx is the one of Run: while it goes on, the session ends because of
// the store, and running jobs have all the time they need.
func (s *session) stop(ctx context.Context, limit time.Duration) error {
	s.endAsking()
	for _, q := range s.queues {
		if waiting := q.close(); len(waiting) > 0 {
			s.spawn(func() { q.handBack(waiting, false) })
		}
	}
	lateClaims := time.AfterFunc(storeGrace, s.endClaims)
	defer lateClaims.Stop()

	if ctx.Err() == nil {
		s.wait(storeGrace, ctx.Done(), s.claimed)
		s.wait(math.MaxInt64, ctx.Done(), s.quiet)
		s.wait(outcomeLimit+callLimit, ctx.Done(), s.idle)
	}
	deadline := time.Now().Add(limit)
	s.wait(min(limit, storeGrace), nil, s.claimed)
	if !s.wait(time.Until(deadline), nil, s.idle) {
		s.interrupt()
	}

	s.endClaims()
	s.endCalls()
	left := func() (n int) {
		for _, q := range s.queues {
			n += q.leftBehind()
		}
		return n
	}
	s.wait(callGrace, nil, func() bool { return s.idle() && s.goroutines() == 0 && left() == 0 })
	s.over.Store(true)

	s.mu.Lock()
	defer s.mu.Unlock()
	result := s.result
	for _, q := range s.queues {
		result.Stranded += q.unfinished()
	}
	result.Handlers, result.Calls = left(), s.live
	if result == (ShutdownError{Returned: result.Returned}) {
		return s.cause
	}
	result.Err = errors.Join(s.cause, s.failure)
	return &result
}

// interrupt ends the contexts of the running jobs, and gives those back whose handlers do not
// return soon after.
func (s *session) interrupt() {
	running := 0
	for _, q := range s.queues {
		running += q.cancelRunning()
	}
	s.update(func() { s.result.TimedOut = running })
	if s.wait(handlerGrace, nil, s.idle) {
		return
	}
	for _, q := range s.queues {
		if rest := q.takeRunning(); len(rest) > 0 {
			s.update(func() { s.live -= len(rest) }) // From here on they count as handlers.
			s.spawn(func() { q.handBack(rest, true) })
		}
	}
	s.wait(storeGrace, nil, s.idle)
}

// wait waits until done returns true, and returns false if that takes too long or early is
// closed before.
func (s *session) wait(limit time.Duration, early <-chan struct{}, done func() bool) bool {
	timer := time.NewTimer(limit)
	defer timer.Stop()
	for !done() {
		select {
		case <-s.changed:
		case <-early:
			return done()
		case <-timer.C:
			return done()
		}
	}
	return true
}

// claimed reports whether no claim can bring more jobs.
func (s *session) claimed() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.claimers == 0
}

func (s *session) goroutines() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.live
}

// quiet reports whether no handler has to return any more.
func (s *session) quiet() bool {
	for _, q := range s.queues {
		if q.anyRunning() {
			return false
		}
	}
	return true
}

// idle reports whether every job that was claimed has ended.
func (s *session) idle() bool {
	for _, q := range s.queues {
		if q.unfinished() > 0 {
			return false
		}
	}
	return true
}

// returned and stranded count jobs once the session is about to end.
func (s *session) returned(n int) {
	s.update(func() {
		if s.stopping() || s.cause != nil {
			s.result.Returned += n
		}
	})
}

func (s *session) stranded(n int, err error) {
	s.update(func() {
		if !s.stopping() && s.cause == nil {
			return
		}
		s.result.Stranded += n
		if s.failure == nil && !errors.Is(err, s.cause) {
			s.failure = err
		}
	})
}

// pauses are the times to wait between tries of a call that fails.
type pauses struct{ last time.Duration }

func (p *pauses) next() time.Duration {
	p.last = min(max(2*p.last, 100*time.Millisecond), 5*time.Second)
	return p.last
}

// sleep waits, and returns false if ctx ends before.
func sleep(ctx context.Context, d time.Duration) bool {
	if ctx.Err() != nil {
		return false
	}
	if d <= 0 {
		return true
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		return false
	}
}
