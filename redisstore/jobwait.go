package redisstore

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/redis/rueidis"

	exyron "github.com/DragonUncaged/exyron-go"
)

const (
	// endsEvery is how often the store looks whether the jobs that are waited for have ended.
	endsEvery = time.Second
	// statusSize is how many jobs one part of such a look asks for. The driver would open another
	// connection for 2000.
	statusSize = 512
)

// ends is what all calls of JobWait share.
type ends struct {
	driver rueidis.ClientOption // for the connection of the events
	every  time.Duration        // is endsEvery, but not in every test

	mu    sync.Mutex
	jobs  map[string]*awaited // by id
	watch *watch              // nil if nobody has waited for a while
}

// awaited is a job whose end is waited for.
type awaited struct {
	calls int           // that wait for it
	queue string        // empty until one of them has read the job
	look  chan struct{} // closed when it is worth reading the job again
}

// watch is what goes on while anybody waits: a goroutine that looks at the jobs, and events that let
// it know sooner.
type watch struct {
	events *events
	now    chan struct{}   // holds a value if the next look must not wait for its time
	recent map[string]bool // queues of jobs that were waited for since the last look
}

// JobWait implements [exyron.JobWaiter].
//
// Redis tells the store when a job is completed or dead, so JobWait sees that at once. The store also
// asks for the status of all jobs that are waited for, about once a second and with all of them in one
// go. So if a message is lost, or Redis does not let the store listen, JobWait takes about a second. The
// same goes for a job with [exyron.StatusFailed], for which Redis sends no message.
//
// While Redis cannot be reached, is loading its data or is held up by a script, it goes on trying. If
// Redis refuses to read the job for any other reason, it returns that error.
func (s *Store) JobWait(ctx context.Context, id string) (*exyron.Job, error) {
	for {
		w := s.expect(id) // before the job is read, or its end could be missed after that
		job, err := s.Job(ctx, id)
		if (err == nil && job.Status.Ended()) || (err != nil && !passes(err)) {
			s.leave(id, w)
			return job, err
		}
		queue, trouble := "", ""
		if err != nil {
			trouble = err.Error()
		} else {
			queue = job.Queue
		}
		s.watchFor(w, queue) //nolint:contextcheck // The goroutine that it may start is for all calls.
		select {
		case <-w.look:
			err = nil
		case <-ctx.Done():
			err = ctx.Err()
			if trouble != "" {
				err = fmt.Errorf("%w; the last try to read the job failed: %s", err, trouble)
			}
		case <-s.life.Done():
			err = exyron.ErrStoreClosed
		}
		s.leave(id, w)
		if err != nil {
			return nil, err
		}
	}
}

// passes reports whether a call can work later that Redis has not answered or has refused now.
func passes(err error) bool {
	if errors.Is(err, errNoAnswer) {
		return true
	}
	refusal, ok := errors.AsType[*rueidis.RedisError](err)
	return ok && (refusal.IsLoading() || strings.HasPrefix(refusal.Error(), "BUSY "))
}

// expect registers a call that waits for a job.
func (s *Store) expect(id string) *awaited {
	s.ends.mu.Lock()
	defer s.ends.mu.Unlock()
	w := s.ends.jobs[id]
	if w == nil {
		w = &awaited{look: make(chan struct{})}
		s.ends.jobs[id] = w
	}
	w.calls++
	return w
}

// leave undoes expect.
func (s *Store) leave(id string, w *awaited) {
	s.ends.mu.Lock()
	defer s.ends.mu.Unlock()
	if w.calls--; w.calls == 0 && s.ends.jobs[id] == w {
		delete(s.ends.jobs, id)
	}
}

// hint lets the calls that wait for a job read it again. Unless ended is true, it is only for those
// that could not read it before.
func (s *Store) hint(id string, ended bool) {
	s.ends.mu.Lock()
	defer s.ends.mu.Unlock()
	if w := s.ends.jobs[id]; w != nil && (ended || w.queue == "") {
		delete(s.ends.jobs, id) // Who comes back makes a new one.
		close(w.look)
	}
}

// watchFor makes sure that the end of a job is noticed. queue is empty if it is not known.
func (s *Store) watchFor(w *awaited, queue string) {
	s.ends.mu.Lock()
	defer s.ends.mu.Unlock()
	if s.ends.watch == nil {
		s.ends.watch = s.newWatch()
	}
	if queue != "" {
		w.queue = queue
		s.ends.watch.recent[queue] = true
		s.ends.watch.events.listen(queue)
	}
}

func (s *Store) newWatch() *watch {
	w := &watch{
		events: newEvents(s.life, s.ends.driver, s.names.prefix),
		now:    make(chan struct{}, 1),
		recent: map[string]bool{},
	}
	w.events.spawn = s.spawn
	w.events.ended = func(id string) { s.hint(id, true) }
	w.events.heard = func() {
		select {
		case w.now <- struct{}{}:
		default:
		}
	}
	s.spawn(func() { s.keepWatch(s.life, w) })
	return w
}

// keepWatch looks at the jobs that are waited for about once a second, and at once when a queue is
// heard. It returns a second or two after the last call, so that calls one after another do not need a
// new connection each.
func (s *Store) keepWatch(ctx context.Context, w *watch) {
	defer w.events.close()
	ticker := time.NewTicker(s.ends.every)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if !s.renew(w) { //nolint:contextcheck // The events have a context of their own, which ends with this one.
				return
			}
		case <-w.now:
		}
		s.lookAtEnds(ctx)
	}
}

// renew lets w listen to the queues that are waited for now, or were since the last call. If there is
// none, it takes w away and returns false.
func (s *Store) renew(w *watch) bool {
	s.ends.mu.Lock()
	defer s.ends.mu.Unlock()
	queues := w.recent
	w.recent = map[string]bool{}
	for _, job := range s.ends.jobs {
		if job.queue != "" {
			queues[job.queue] = true
		}
	}
	if len(queues) == 0 && len(s.ends.jobs) == 0 {
		s.ends.watch = nil
		return false
	}
	w.events.keep(queues)
	return true
}

// lookAtEnds asks for the status of all jobs that are waited for. After an error the next look tries
// again.
func (s *Store) lookAtEnds(ctx context.Context) {
	s.ends.mu.Lock()
	ids := make([]string, 0, len(s.ends.jobs))
	for id := range s.ends.jobs {
		ids = append(ids, id)
	}
	s.ends.mu.Unlock()
	for part := range slices.Chunk(ids, statusSize) {
		replies := s.askAll(ctx, len(part), func() []rueidis.RedisResult {
			commands := make([]rueidis.Completed, len(part))
			for i, id := range part {
				commands[i] = s.client.B().Hget().Key(s.names.job(id)).Field("status").Build()
			}
			return s.client.DoMulti(ctx, commands...)
		})
		for i, reply := range replies {
			status, err := reply.ToString()
			if passes(err) {
				continue
			}
			// Without a status, the job is gone or cannot be read. Its calls find out which.
			s.hint(part[i], err != nil || exyron.Status(status).Ended())
		}
	}
}
