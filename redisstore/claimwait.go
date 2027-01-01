package redisstore

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"time"

	"github.com/redis/rueidis"

	exyron "github.com/DragonUncaged/exyron-go"
)

const (
	lookEvery = time.Second // belongs to the storage format, as does lookLimit
	lookLimit = 100         // jobs that one look moves to their queues at most

	// grace is how long a wait that was ended may still take to find out whether it has got a job.
	grace = 2 * time.Second
	// firstRest and lookEvery limit the time between two waits of which the first came to nothing.
	firstRest = 100 * time.Millisecond
)

// wait is one call of ClaimWait that waits for a job.
type wait struct {
	queue string
	ended chan struct{}
	end   func() // closes ended; can be called again
}

// ClaimWait implements [exyron.Waiter].
//
// It sees a job without a priority at once, and any other within about a second: one with a
// priority, one that was put back, and those of a resumed queue. All calls share one connection,
// where the first of them waits at Redis. The others also see their jobs within about a second.
//
// It also moves jobs that are due to their queues, about once a second. When the context ends, it
// returns within two seconds, even if Redis does not answer.
func (s *Store) ClaimWait(ctx context.Context, queue string, limit int) ([]exyron.Claim, error) {
	if err := ctx.Err(); err != nil || limit < 1 {
		return s.Claim(ctx, queue, limit) // It has nothing to wait for.
	}
	late, cancel := outlive(ctx)
	defer cancel()
	claims, err := s.claimWait(ctx, late, queue, limit)
	if err != nil && ctx.Err() != nil {
		err = ctx.Err()
	}
	return claims, err
}

// outlive returns a context for calls that may claim a job. It goes on for a while after ctx has
// ended, or a job could be claimed without anybody knowing.
func outlive(ctx context.Context) (context.Context, func()) {
	late, cancel := context.WithCancel(context.WithoutCancel(ctx))
	detach := context.AfterFunc(ctx, func() { time.AfterFunc(grace, cancel) })
	return late, func() {
		detach()
		cancel()
	}
}

// claimWait claims and waits in turn until there is a job. ctx says how long to go on, and late is
// for the calls.
func (s *Store) claimWait(ctx, late context.Context, queue string, limit int) ([]exyron.Claim, error) {
	rest := firstRest
	for {
		claims, err := s.Claim(late, queue, limit)
		if err != nil || len(claims) > 0 {
			return claims, err
		}
		w, err := s.beginWait(queue) //nolint:contextcheck // The look that it may start is for all calls.
		if err != nil {
			return nil, err
		}
		detach := context.AfterFunc(ctx, w.end)
		claims, vain, err := s.await(late, w)
		if vain {
			// Without a rest this could go round and round, for example while the queue is paused.
			select {
			case <-w.ended:
			case <-time.After(rest):
			}
			rest = min(2*rest, lookEvery)
		} else {
			rest = firstRest
		}
		detach()
		s.leaveWait(w)
		if err != nil || len(claims) > 0 {
			return claims, err
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
}

// beginWait registers a wait, and lets a goroutine look for jobs for as long as there is one.
func (s *Store) beginWait(queue string) (*wait, error) {
	ended := make(chan struct{})
	w := &wait{queue: queue, ended: ended, end: sync.OnceFunc(func() { close(ended) })}
	s.mu.Lock()
	defer s.mu.Unlock()
	switch {
	case s.closed:
		return nil, exyron.ErrStoreClosed
	case s.mismatch != nil:
		return nil, s.mismatch
	}
	s.waits[w] = struct{}{}
	s.waiting.Add(1)
	if !s.looking {
		s.looking = true
		s.running.Go(func() { s.look(s.life) })
	}
	return w, nil
}

func (s *Store) leaveWait(w *wait) {
	s.mu.Lock()
	delete(s.waits, w)
	s.mu.Unlock()
	s.waiting.Done()
}

// endWaits ends the waits for which over returns true, as if their time was up.
func (s *Store) endWaits(over func(queue string) bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for w := range s.waits {
		if over(w.queue) {
			w.end()
		}
	}
}

// look asks about once a second for what the blocking command does not see, for all queues that
// are waited for, and ends the waits of those that have a job. It returns when nobody waits.
func (s *Store) look(ctx context.Context) {
	timer := time.NewTimer(lookEvery)
	defer timer.Stop()
	for {
		select {
		case <-timer.C:
		case <-ctx.Done():
			return
		}
		queues := s.awaited()
		if len(queues) == 0 {
			return
		}
		if s.lookOnce(ctx, queues) {
			timer.Reset(0)
		} else {
			timer.Reset(lookEvery)
		}
	}
}

// awaited returns the queues that are waited for. If there are none, the look is over.
func (s *Store) awaited() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	seen := map[string]bool{}
	var queues []string
	for w := range s.waits {
		if !seen[w.queue] {
			seen[w.queue] = true
			queues = append(queues, w.queue)
		}
	}
	s.looking = len(queues) > 0
	return queues
}

// lookOnce reports whether more jobs may be due. After an error the next look tries again.
func (s *Store) lookOnce(ctx context.Context, queues []string) (more bool) {
	if s.usable(ctx) != nil {
		return false
	}
	keys := []string{s.names.scheduled, s.names.jobPrefix, s.names.prefix, s.names.paused}
	const asked = "" // The script can also tell whether a queue is paused.
	args := append([]string{strconv.Itoa(lookLimit), asked}, queues...)
	reply, err := s.run(ctx, s.scripts.lookForJobs, keys, args).ToArray()
	if err != nil || len(reply) < 2 {
		return false
	}
	found := map[string]bool{}
	for _, name := range reply[2:] {
		if queue, err := name.ToString(); err == nil {
			found[queue] = true
		}
	}
	s.endWaits(func(queue string) bool { return found[queue] })
	removed, err := reply[1].AsInt64()
	return err == nil && removed >= lookLimit
}

// await waits for a job at Redis until w ends. vain says that something was in the way of the wait
// or of the job, so that it is better not to wait again at once.
func (s *Store) await(ctx context.Context, w *wait) (claims []exyron.Claim, vain bool, err error) {
	select {
	case s.line.turn <- struct{}{}:
	case <-w.ended:
		return nil, false, nil
	}
	id, err := s.pop(ctx, w)
	switch {
	case errors.Is(err, errNoAnswer):
		// If Redis has popped a job, its id is in the processing list, and the next call of Recover
		// from any program puts it back. So it does no harm to wait again.
		return nil, true, nil
	case err != nil:
		return nil, false, fmt.Errorf("redisstore: wait for a job: %w", err)
	case id == "":
		return nil, false, nil
	}
	claims, err = s.activate(ctx, w.queue, id)
	return claims, err == nil && len(claims) == 0, err
}

// pop waits until Redis has moved the id of a job to the processing list, and returns it, or an
// empty text if there was none until w ended. The caller must have the turn, and pop gives it up.
func (s *Store) pop(ctx context.Context, w *wait) (string, error) {
	q := s.names.of(w.queue)
	answer := make(chan rueidis.RedisResult, 1)
	if !s.spawn(func() {
		reply := s.line.pop(context.WithoutCancel(ctx), q.ready, q.processing, w.ended)
		<-s.line.turn
		answer <- reply
	}) {
		<-s.line.turn
		return "", exyron.ErrStoreClosed
	}

	ended := w.ended
	var again <-chan time.Time
	pause := 5 * time.Millisecond
	for {
		select {
		case reply := <-answer:
			id, err := reply.ToString()
			if rueidis.IsRedisNil(err) {
				return "", nil
			}
			if lost := reply.NonRedisError(); lost != nil {
				err = s.visible(ctx, lost)
			}
			return id, err
		case <-ctx.Done():
			return "", ctx.Err()
		case <-ended:
			ended = nil
		case <-again:
		}
		// Closing the connection instead could lose an id that Redis has just popped. This call can
		// overtake the one that it has to end, so it is repeated.
		s.unblock(ctx)
		again = time.After(pause)
		pause = min(2*pause, 500*time.Millisecond)
	}
}

// unblock lets the blocking command return as if its time was up, if the server allows that.
func (s *Store) unblock(ctx context.Context) {
	id := s.line.id.Load()
	if id == unknown || id == refused {
		return
	}
	s.ask(ctx, func() rueidis.RedisResult {
		return s.client.Do(ctx, s.client.B().Arbitrary("CLIENT", "UNBLOCK", strconv.FormatInt(id, 10), "TIMEOUT").Build())
	})
}

// activate claims the job whose id is in the processing list. The job that it returns can be another
// one with a higher priority. It returns none if the queue is paused, or if another program has put
// the id back meanwhile.
func (s *Store) activate(ctx context.Context, queue, id string) ([]exyron.Claim, error) {
	token := id + ":" + rand.Text()
	q := s.names.of(queue)
	keys := []string{q.active, s.names.jobPrefix, s.names.paused, q.processing, q.priority, q.seq}
	args := []string{token, timeText(), id, queue}
	reply := s.run(ctx, s.scripts.activateJob, keys, args)
	resent := hasNoAnswer(reply)
	if resent {
		reply = s.run(ctx, s.scripts.activateJob, keys, args)
	}
	list, err := reply.AsStrSlice()
	if rueidis.IsRedisNil(err) {
		if resent {
			// The first try can have claimed the job under this token. Then it goes back.
			claim := exyron.Claim{Job: &exyron.Job{ID: id, Queue: queue}, Token: token}
			_, _ = s.release(ctx, []exyron.Claim{claim}, false)
		}
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("redisstore: claim the job that was waited for: %w", err)
	}
	return s.take(ctx, list)
}
