package exyron

import (
	"context"
	"sync"
	"time"
)

// phase is a part of the life of a session during which the store is called. It is a context
// that ends with that part, and it makes the contexts of the calls, each of which also ends
// callLimit after its call began.
//
// A context from context.WithTimeout would do that. But each one enters itself in a list of
// its parent, which is the same for all goroutines of the session, and allocates a timer and a
// channel, for every call. So a context here is used again for the next call when its call has
// returned in time. The time limit of each call is exact, and the timer is the same one.
type phase struct {
	context.Context
	end context.CancelFunc

	mu   sync.Mutex
	idle []*callContext // those that wait for their next call
}

func newPhase(parent context.Context) *phase {
	p := &phase{}
	p.Context, p.end = context.WithCancel(parent)
	return p
}

// call makes one call of the store.
//
//nolint:contextcheck // The context of the call comes from the phase, which the linter cannot see.
func (p *phase) call(f func(context.Context) error) error {
	p.mu.Lock()
	var c *callContext
	if last := len(p.idle) - 1; last >= 0 {
		c, p.idle[last] = p.idle[last], nil
		p.idle = p.idle[:last]
	}
	p.mu.Unlock()
	if c == nil {
		c = newCallContext(p.Context)
	}
	c.begin()
	if err := p.Err(); err != nil {
		c.cancel(err) // The context may not know yet, and a call must not begin after the end.
	}
	defer func() {
		if c.rest() {
			p.mu.Lock()
			p.idle = append(p.idle, c)
			p.mu.Unlock()
		}
	}()
	return f(c)
}

// sleep waits, and returns false if the phase ends before.
func (p *phase) sleep(d time.Duration) bool { return sleep(p.Context, d) }

// callContext is the context of a call of the store, and then of the next one, and so on until it
// has ended. That it does like one from context.WithTimeout: with its parent, and with the same
// errors.
//
// The context package cannot look into a context of another package. It asks one for the method
// AfterFunc when a context is derived from it, and would start a goroutine for each such context
// if there was none: see propagateCancel in context.go, line 475 in Go 1.26.0.
type callContext struct {
	parent context.Context
	done   chan struct{}
	timer  *time.Timer // ends the context when the time of a call is up
	detach func() bool // from the parent

	mu       sync.Mutex
	deadline time.Time // of the call that is under way
	err      error     // why done is closed
	watchers map[*watcher]struct{}
}

// watcher is a function to call when a callContext has ended.
type watcher struct{ f func() }

func newCallContext(parent context.Context) *callContext {
	c := &callContext{parent: parent, done: make(chan struct{})}
	c.mu.Lock() // Until both are set, neither of the two functions can go on.
	defer c.mu.Unlock()
	c.timer = time.AfterFunc(callLimit, func() { c.cancel(context.DeadlineExceeded) })
	c.detach = context.AfterFunc(parent, func() { c.cancel(parent.Err()) })
	return c
}

// begin starts the time of a call.
func (c *callContext) begin() {
	c.mu.Lock()
	c.deadline = time.Now().Add(callLimit)
	c.mu.Unlock()
	c.timer.Reset(callLimit)
}

// rest is for the end of a call. It reports whether the context can serve another one.
func (c *callContext) rest() bool {
	if !c.timer.Stop() {
		// The time was up just now. The timer ends the context, at once or in a moment, so the
		// next call must not get it.
		return false
	}
	c.mu.Lock()
	again := c.err == nil && len(c.watchers) == 0
	c.mu.Unlock()
	if !again {
		// The call has left something that waits for the end of its context, which a context
		// from context.WithTimeout would end now.
		c.cancel(context.Canceled)
	}
	return again
}

func (c *callContext) cancel(err error) {
	c.mu.Lock()
	if c.err != nil {
		c.mu.Unlock()
		return
	}
	c.err = err
	close(c.done)
	watchers := c.watchers
	c.watchers = nil
	c.mu.Unlock()
	c.timer.Stop()
	c.detach()
	for w := range watchers {
		go w.f()
	}
}

// Deadline implements [context.Context].
func (c *callContext) Deadline() (time.Time, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.deadline, true
}

// Done implements [context.Context].
func (c *callContext) Done() <-chan struct{} { return c.done }

// Err implements [context.Context].
func (c *callContext) Err() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.err
}

// Value implements [context.Context]. [context.Cause] also asks here: it finds the parent, and
// so its cause if the parent has ended, and takes Err otherwise.
func (c *callContext) Value(key any) any { return c.parent.Value(key) }

// AfterFunc is the method that [context.AfterFunc] and the contexts that are derived from this
// one use, see above.
func (c *callContext) AfterFunc(f func()) (stop func() bool) {
	w := &watcher{f: f}
	c.mu.Lock()
	ended := c.err != nil
	if !ended {
		if c.watchers == nil {
			c.watchers = map[*watcher]struct{}{}
		}
		c.watchers[w] = struct{}{}
	}
	c.mu.Unlock()
	if ended {
		go f()
		return func() bool { return false }
	}
	return func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		_, waiting := c.watchers[w]
		delete(c.watchers, w)
		return waiting
	}
}
