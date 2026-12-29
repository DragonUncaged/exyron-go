package rpc

import (
	"context"
	"errors"
	"sync"
)

var (
	// errStopping is why a call ends that the server cuts off because it stops.
	errStopping = errors.New("the server is stopping")
	// errFull is why a call is not let in that would have to wait for a job.
	errFull = errors.New("too many calls wait for a job")
)

// calls holds the calls that the server ends when it stops: those that wait for a job, and the
// streams. A call in it costs an entry in a map, and no goroutine.
type calls struct {
	limit int // how many may be in it at once; 0 for any number

	mu      sync.Mutex
	stopped bool
	last    int
	cancel  map[int]context.CancelCauseFunc
}

func newCalls(limit int) *calls {
	return &calls{limit: limit, cancel: map[int]context.CancelCauseFunc{}}
}

// enter lets a call in, which stop will end with cancel. It returns errStopping after stop, and
// errFull if no more calls may be in. Otherwise the caller has to call leave.
func (c *calls) enter(cancel context.CancelCauseFunc) (leave func(), err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	switch {
	case c.stopped:
		return nil, errStopping
	case c.limit > 0 && len(c.cancel) >= c.limit:
		return nil, errFull
	}
	c.last++
	key := c.last
	c.cancel[key] = cancel
	return func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		delete(c.cancel, key)
	}, nil
}

// stop ends every call that is in, with errStopping as the cause, and lets no other one in.
func (c *calls) stop() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.stopped = true
	for _, cancel := range c.cancel {
		cancel(errStopping)
	}
}

// count returns how many calls are in.
func (c *calls) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.cancel)
}
