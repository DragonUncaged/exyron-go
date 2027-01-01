package exyron

import (
	"context"
	"time"
)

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

// offer gives a job to the goroutines of the slots.
func (q *workQueue) offer(a *attempt) {
	select {
	case q.ready <- a:
	case <-q.session.asking.Done(): // The stop gives it back.
	}
}
