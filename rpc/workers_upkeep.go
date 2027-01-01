package rpc

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/DragonUncaged/exyron-go"
)

const (
	// These are the ones of a worker of the library, see its session.
	promoteEvery = time.Second // or sooner, if the store says that a job is due
	promoteLimit = 500         // jobs for each call

	// storeCallLimit is how long one call of the store may take that no caller waits for.
	storeCallLimit = 10 * time.Second

	// forgetAfter is how long the server looks after a queue for which no worker has called. In
	// that time every claim that a worker got or renewed here has ended, is renewed at another
	// server, or was put back.
	forgetAfter = 5 * time.Minute
)

// keeper does the regular work that keeps jobs moving, for workers that cannot do it because they
// do not reach the store. A worker of the library does the same for its own queues: it moves the
// jobs that are due to their queues, and puts back the jobs of workers that are gone.
//
// Moving the jobs that are due is one call for all queues, so the keeper does it for as long as
// it runs. Putting jobs back is a call for each queue. The keeper does it for the queues that
// workers call for, and learns of a queue from keep. It looks after no more than limit queues at
// the same time, since each one costs a call of the store every time that jobs are put back.
type keeper struct {
	store  exyron.Storage
	report func(ctx context.Context, err error)
	limit  int // set before start and not changed after

	// The times, which tests shorten. They are set before start and not changed after.
	promoteEvery, recoverEvery, recoverAfter, forgetAfter time.Duration

	mu     sync.Mutex
	queues map[string]*kept
	fresh  chan struct{} // closed, and replaced, when a queue is added
}

// kept is a queue that the keeper looks after.
type kept struct {
	used  time.Time // when a worker last called for it
	due   time.Time // when its jobs are to be put back next
	retry pauses    // after calls that failed
}

func newKeeper(store exyron.Storage, report func(ctx context.Context, err error), limit int) *keeper {
	return &keeper{
		store:        store,
		report:       report,
		limit:        limit,
		promoteEvery: promoteEvery,
		recoverEvery: exyron.RecoverEvery,
		recoverAfter: exyron.RecoverAfter,
		forgetAfter:  forgetAfter,
		queues:       map[string]*kept{},
		fresh:        make(chan struct{}),
	}
}

// start begins the regular work, which goes on until ctx is over. waits is told when it has
// ended.
func (k *keeper) start(ctx context.Context, waits *pending) {
	for _, work := range []func(context.Context){k.promoteJobs, k.recoverJobs} {
		waits.begin()
		go func() {
			defer waits.end()
			work(ctx)
		}()
	}
}

// keep tells the keeper that a worker has called for a queue. From then on the keeper puts back
// the jobs of that queue whose workers are gone, until no worker has called for it for some time.
//
// It reports false, and changes nothing, for a queue that the keeper does not look after while it
// looks after as many as it may. There is room again once it has forgotten one.
func (k *keeper) keep(queue string) bool {
	k.mu.Lock()
	defer k.mu.Unlock()
	q := k.queues[queue]
	if q == nil {
		if len(k.queues) >= k.limit {
			return false
		}
		q = &kept{}
		k.queues[queue] = q
		close(k.fresh)
		k.fresh = make(chan struct{})
	}
	q.used = time.Now()
	return true
}

// count returns how many queues the keeper looks after.
func (k *keeper) count() int {
	k.mu.Lock()
	defer k.mu.Unlock()
	return len(k.queues)
}

// promoteJobs moves the jobs that are due. It sleeps until the next one is, but not for long,
// because another program can add one that is due sooner.
func (k *keeper) promoteJobs(ctx context.Context) {
	var retry pauses
	for {
		wait, err := k.promote(ctx)
		switch {
		case ctx.Err() != nil:
			return
		case err != nil:
			k.report(ctx, fmt.Errorf("move the jobs that are due to their queues: %w", err))
			if errors.Is(err, exyron.ErrStoreClosed) {
				return
			}
			wait = retry.next()
		default:
			retry = pauses{}
		}
		if !rest(ctx, wait, nil) {
			return
		}
	}
}

// promote moves jobs once, and returns how long to wait before the next time.
func (k *keeper) promote(ctx context.Context) (time.Duration, error) {
	ctx, cancel := context.WithTimeout(ctx, storeCallLimit)
	defer cancel()
	promoted, next, err := k.store.Promote(ctx, promoteLimit)
	if err != nil {
		return 0, err
	}
	if promoted == promoteLimit {
		return 0, nil
	}
	if next.IsZero() {
		return k.promoteEvery, nil
	}
	wait := time.Until(next)
	switch {
	case wait > 0: // Jobs that are due one shortly after the other are moved together.
		return min(max(wait, k.promoteEvery/50), k.promoteEvery), nil
	case promoted > 0:
		return 0, nil // There are more.
	default:
		return k.promoteEvery, nil // The clock of the store is behind.
	}
}

// recoverJobs puts back the jobs of the queues whose workers are gone: for each queue at once
// when the keeper learns of it, and then as often as every program does that works for a queue.
func (k *keeper) recoverJobs(ctx context.Context) {
	for {
		queue, wait, fresh := k.next(time.Now())
		if queue == "" {
			if !rest(ctx, wait, fresh) {
				return
			}
			continue
		}
		err := k.putBack(ctx, queue)
		switch {
		case ctx.Err() != nil:
			return
		case err != nil:
			k.report(ctx, fmt.Errorf("put back the jobs of the queue %q whose workers are gone: %w", queue, err))
			if errors.Is(err, exyron.ErrStoreClosed) {
				return
			}
		}
		k.done(queue, err)
	}
}

// next returns a queue whose jobs are to be put back now. If there is none, it returns how long
// to wait for the next one, which is negative if no queue is left, and a channel that is closed
// when a queue is added. It forgets the queues for which no worker has called for some time.
func (k *keeper) next(now time.Time) (queue string, wait time.Duration, fresh <-chan struct{}) {
	k.mu.Lock()
	defer k.mu.Unlock()
	wait = -1
	for name, q := range k.queues {
		switch until := q.due.Sub(now); {
		case now.Sub(q.used) >= k.forgetAfter:
			delete(k.queues, name)
		case until <= 0:
			q.due = now.Add(k.recoverEvery) // done sets it again when the call has returned.
			return name, 0, nil
		case wait < 0 || until < wait:
			wait = until
		}
	}
	return "", wait, k.fresh
}

// putBack puts back the jobs of one queue whose workers are gone.
func (k *keeper) putBack(ctx context.Context, queue string) error {
	ctx, cancel := context.WithTimeout(ctx, storeCallLimit)
	defer cancel()
	_, err := k.store.Recover(ctx, queue, k.recoverAfter)
	return err
}

// done says when a queue is due next, after a call for it that returned err.
func (k *keeper) done(queue string, err error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	q := k.queues[queue]
	if q == nil {
		return
	}
	if err != nil {
		q.due = time.Now().Add(q.retry.next())
		return
	}
	q.retry = pauses{}
	q.due = time.Now().Add(k.recoverEvery)
}

// rest waits for d, or until fresh is closed, and reports whether ctx still goes on then. With a
// negative d it waits for fresh alone.
func rest(ctx context.Context, d time.Duration, fresh <-chan struct{}) bool {
	if ctx.Err() != nil {
		return false
	}
	var over <-chan time.Time
	if d >= 0 {
		timer := time.NewTimer(d)
		defer timer.Stop()
		over = timer.C
	}
	select {
	case <-over:
	case <-fresh:
	case <-ctx.Done():
		return false
	}
	return true
}

// pauses are the times to wait between tries of a call that fails: from a tenth of a second to 5
// seconds, like those of a worker of the library.
type pauses struct{ last time.Duration }

func (p *pauses) next() time.Duration {
	p.last = min(max(2*p.last, 100*time.Millisecond), 5*time.Second)
	return p.last
}

// pending counts what a server still does with the store when it stops and no call asks for it
// any more: the regular work of the keeper, and the calls of workers that give jobs back. Run
// waits for it, so that a program can close the store once Run has returned.
type pending struct {
	mu    sync.Mutex
	count int
	idle  chan struct{} // closed when count falls to zero; nil while nobody waits for that
}

// begin counts one more. The caller has to call end.
func (p *pending) begin() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.count++
}

func (p *pending) end() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.count--
	if p.count == 0 && p.idle != nil {
		close(p.idle)
		p.idle = nil
	}
}

// done returns a channel that is closed once nothing is counted.
func (p *pending) done() <-chan struct{} {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.count == 0 {
		idle := make(chan struct{})
		close(idle)
		return idle
	}
	if p.idle == nil {
		p.idle = make(chan struct{})
	}
	return p.idle
}
