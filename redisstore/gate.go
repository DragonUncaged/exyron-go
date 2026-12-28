package redisstore

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"sync"
)

const (
	ringScale = 10 // The driver has room for 2^ringScale commands without an answer.
	// directLimit is how many calls may be under way when another one is made directly. The rest of
	// the room is for what the driver sends by itself.
	directLimit = 1<<ringScale - 24
)

// errNotNow is the error of a call that would have needed a new connection while direct calls were
// under way. Nothing was sent.
var errNotNow = errors.New("the connection was lost, and calls that cannot wait for a new one are still under way")

// gate decides which calls of the driver are made directly, by the goroutine that wants the answer.
// The others have a goroutine of their own, so that nobody has to wait for the driver longer than a
// context lasts.
//
// The driver looks at the context of a call before it sends anything, and while it waits for the
// answer. It does not in two places, here in version 1.0.81:
//
//   - mux.go, line 172, in _pipe: a call waits while another one makes a new connection.
//   - ring.go, line 62, in PutOne, and line 78, in PutMulti: a call waits for room when there are
//     1,024 commands without an answer.
//
// So a call is direct only while the connection is proven. That is when a call has got its answer that
// began after the last trouble: after the last new connection was begun, and after the last call that
// ended without its answer. Redis answers in order, so all commands before it are answered too, and
// what still waits for an answer belongs to calls that are counted here.
//
//   - No direct call waits for a connection. Making one is trouble, so no direct call begins until it is
//     there, and if one is under way, dial refuses at once. All that waited for the connection
//     then return errNotNow, and are made again in the other way.
//   - No direct call waits for room. They begin only below directLimit, and no other call begins while a
//     direct one is under way.
//
// The other calls get their turn after the direct ones that are already under way, because no direct call
// begins while one of them waits for that.
type gate struct {
	mu      sync.Mutex
	alone   sync.Cond // direct is 0
	direct  int       // direct calls under way
	others  int       // calls under way that have a goroutine of their own
	waiting int       // calls that begin when direct is 0
	proven  bool
	trouble uint64 // counts it, so that a call can tell whether there was any since it began
	shut    bool   // no more direct calls
}

func newGate() *gate {
	g := &gate{}
	g.alone.L = &g.mu
	return g
}

// enter begins a direct call, if there may be one now. leave has to follow.
func (g *gate) enter() (since uint64, ok bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if !g.proven || g.waiting > 0 || g.direct+g.others >= directLimit {
		return 0, false
	}
	g.direct++
	return g.trouble, true
}

// leave ends a direct call. err is nil if there was an answer.
func (g *gate) leave(since uint64, err error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.direct--
	g.learn(since, err)
	if g.direct == 0 {
		g.alone.Broadcast()
	}
}

// around makes a call that need not be direct. It can take longer than the context of the call lasts.
func (g *gate) around(call func() error) {
	for err := errNotNow; errors.Is(err, errNotNow); {
		g.mu.Lock()
		g.waiting++
		for g.direct > 0 {
			g.alone.Wait()
		}
		g.waiting--
		g.others++
		since := g.trouble
		g.mu.Unlock()

		err = call()

		g.mu.Lock()
		g.others--
		g.learn(since, err)
		g.mu.Unlock()
	}
}

// learn draws the conclusion from the end of a call. g.mu must be held.
func (g *gate) learn(since uint64, err error) {
	if err != nil {
		g.fail()
	} else if since == g.trouble && !g.shut {
		g.proven = true
	}
}

// fail notes trouble. g.mu must be held.
func (g *gate) fail() {
	g.proven = false
	g.trouble++
}

// dial returns a function that connects as next does, unless a direct call would have to wait for it.
func (g *gate) dial(next dialFunc) dialFunc {
	return func(ctx context.Context, address string, dialer *net.Dialer, config *tls.Config) (net.Conn, error) {
		g.mu.Lock()
		g.fail()
		refused := g.direct > 0
		g.mu.Unlock()
		if refused {
			return nil, errNotNow
		}
		return next(ctx, address, dialer, config)
	}
}

// close lets no more direct calls begin.
func (g *gate) close() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.shut = true
	g.fail()
}

// wait waits until no direct call is under way.
func (g *gate) wait() {
	g.mu.Lock()
	defer g.mu.Unlock()
	for g.direct > 0 {
		g.alone.Wait()
	}
}
