package redisstore

import (
	"context"
	"crypto/tls"
	"errors"
	"math/rand/v2"
	"net"
	"runtime/metrics"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	exyron "github.com/DragonUncaged/exyron-go"
)

func answered() error { return nil }

func (g *gate) mustEnter(t *testing.T) (since uint64) {
	t.Helper()
	since, ok := g.enter()
	if !ok {
		t.Fatal("the call is not direct")
	}
	return since
}

func (g *gate) mustNotEnter(t *testing.T, when string) {
	t.Helper()
	if _, ok := g.enter(); ok {
		t.Fatalf("a call is direct %s", when)
	}
}

func TestGateOpensAfterAnAnswer(t *testing.T) {
	g := newGate()
	g.mustNotEnter(t, "before there was an answer")
	g.around(answered)
	first, second := g.mustEnter(t), g.mustEnter(t)
	g.leave(first, errors.New("no answer"))
	g.mustNotEnter(t, "after a call without an answer")
	g.leave(second, nil)
	g.mustNotEnter(t, "after the answer to a call that began before the trouble")
	g.around(answered)
	g.leave(g.mustEnter(t), nil)
	g.close()
	g.mustNotEnter(t, "after the end")
	g.around(answered)
	g.mustNotEnter(t, "after the end and an answer")
}

func TestGateLimit(t *testing.T) {
	g := newGate()
	g.around(answered)
	since := uint64(0)
	for range directLimit {
		since = g.mustEnter(t)
	}
	g.mustNotEnter(t, "although there are too many")
	g.leave(since, nil)
	g.mustEnter(t)
}

// A call that waits for the direct ones to end gets its turn, although the answers to other calls would
// let more direct ones begin.
func TestGateLetsWaitingCallsBegin(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := newGate()
		g.around(answered)
		since := g.mustEnter(t)
		turns := 0
		go g.around(func() error {
			turns++
			return nil
		})
		synctest.Wait()

		g.mu.Lock()
		g.learn(g.trouble, nil) // as if a call that waited too had been first, and had its answer
		g.mu.Unlock()
		if next, ok := g.enter(); ok {
			t.Error("a call is direct while another one waits for the direct ones to end")
			g.leave(next, nil)
		}
		if turns != 0 {
			t.Error("the call began while a direct one was under way")
		}
		g.leave(since, nil)
		synctest.Wait()
		if turns != 1 {
			t.Errorf("the call was made %d times", turns)
		}
		g.leave(g.mustEnter(t), nil)
	})
}

// A new connection is not made while a direct call is under way, which would wait for it. The calls
// that are refused are made again when the direct ones have ended.
func TestGateRefusesToConnect(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := newGate()
		dials := 0
		dial := g.dial(func(context.Context, string, *net.Dialer, *tls.Config) (net.Conn, error) {
			dials++
			return nil, nil
		})
		connect := func() error {
			_, err := dial(t.Context(), "", nil, nil)
			return err
		}
		if err := connect(); err != nil || dials != 1 {
			t.Fatalf("the first connection: %v", err)
		}
		g.around(answered)

		since := g.mustEnter(t)
		if err := connect(); !errors.Is(err, errNotNow) || dials != 1 {
			t.Fatalf("while a direct call is under way, dial made %d connections and returned %v", dials, err)
		}
		g.mustNotEnter(t, "while there is no connection")
		calls := 0
		go g.around(func() error {
			calls++
			return connect()
		})
		synctest.Wait()
		if calls != 0 {
			t.Error("a call began while a direct one was under way")
		}
		g.leave(since, errNotNow)
		synctest.Wait()
		if calls != 1 || dials != 2 {
			t.Errorf("then there were %d calls and %d connections", calls, dials)
		}
		// That call began before the connection, so it takes one more to know that it works.
		g.mustNotEnter(t, "before the new connection is proven")
		g.around(answered)
		g.leave(g.mustEnter(t), nil)

		// A call that is not direct can also be the one that is refused.
		times := 0
		since = 0
		g.around(func() error {
			if times++; times > 1 {
				return nil
			}
			g.mu.Lock()
			g.direct++ // as if one had begun meanwhile
			g.mu.Unlock()
			err := connect()
			go g.leave(since, nil)
			return err
		})
		if times != 2 {
			t.Errorf("the refused call was made %d times", times)
		}
	})
}

// started returns how many goroutines the program has started so far.
func started() uint64 {
	sample := []metrics.Sample{{Name: "/sched/goroutines-created:goroutines"}}
	metrics.Read(sample)
	return sample[0].Value.Uint64()
}

// A call needs no goroutine of its own, also after the connection was lost.
func TestCallsAreDirect(t *testing.T) {
	a := newArea(t)
	p := newProxy(t, a.url)
	store := a.open(p.url)
	job := a.add(store)
	for _, when := range []string{"at first", "after the connection was lost"} {
		before := started()
		for range 1000 {
			a.read(store, job.ID)
		}
		if n := started() - before; n > 100 {
			t.Errorf("%s, %d goroutines were started for 1000 calls", when, n)
		}
		p.drop()
		until(t, "the store works again", func() bool { _, err := store.Job(t.Context(), job.ID); return err == nil })
	}
}

// late notes the longest time that a call went on after the end of its context.
type late struct {
	mu   sync.Mutex
	most time.Duration
}

func (l *late) call(ctx context.Context, limit time.Duration, call func(context.Context) error) error {
	ctx, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	began := time.Now()
	err := call(ctx)
	l.mu.Lock()
	defer l.mu.Unlock()
	l.most = max(l.most, time.Since(began)-limit)
	return err
}

func (l *late) check(t *testing.T) {
	t.Helper()
	if l.most > 2*time.Second {
		t.Errorf("a call went on for %v after the end of its context", l.most)
	}
}

// The connection is lost again and again, and often the server does not answer when a new one is
// made. No call may wait for that longer than its context lasts.
func TestCallsEndWithTheirContext(t *testing.T) {
	a := newArea(t)
	p := newProxy(t, a.url)
	store := a.open(p.url)
	job := a.add(store)
	var l late
	var callers sync.WaitGroup
	end := time.Now().Add(3 * time.Second)
	worked, failed := 0, 0
	for i := range 40 {
		callers.Go(func() {
			for time.Now().Before(end) {
				limit := rand.N(30 * time.Millisecond) //nolint:gosec // no secret
				err := l.call(t.Context(), limit, func(ctx context.Context) error {
					if i%4 == 0 {
						return store.Enqueue(ctx, newJob(), newJob())
					}
					_, err := store.Job(ctx, job.ID)
					return err
				})
				l.mu.Lock()
				if err == nil {
					worked++
				} else {
					failed++
				}
				l.mu.Unlock()
			}
		})
	}
	for time.Now().Before(end) {
		time.Sleep(rand.N(40 * time.Millisecond)) //nolint:gosec // no secret
		p.silent.Store(!p.silent.Load())
		p.drop()
	}
	callers.Wait()
	l.check(t)
	if worked == 0 || failed == 0 {
		t.Errorf("%d calls worked and %d failed, so this shows nothing", worked, failed)
	}
	p.silent.Store(false)
	p.drop()
	until(t, "the store works again", func() bool { _, err := store.Job(t.Context(), job.ID); return err == nil })
	a.read(store, job.ID)
}

// There are more calls than the driver has room for, and none gets an answer.
func TestMoreCallsThanRoom(t *testing.T) {
	a := newArea(t)
	p := newProxy(t, a.url)
	store := a.open(p.url)
	job := a.add(store)
	arrived, release := p.hold("HGETALL")
	defer release()
	var l late
	var callers sync.WaitGroup
	for range 3 << ringScale {
		callers.Go(func() {
			err := l.call(t.Context(), time.Second, func(ctx context.Context) error {
				_, err := store.Job(ctx, job.ID)
				return err
			})
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("the error is %v, want that of the context", err)
			}
		})
	}
	<-arrived
	callers.Wait()
	l.check(t)
	release()
	a.read(store, job.ID)
}

// After a burst of more calls than may be direct, each of them is answered, although other callers never
// pause.
func TestBurstIsAnswered(t *testing.T) {
	a := newArea(t)
	p := newProxy(t, a.url)
	store := a.open(p.url)
	job := a.add(store)
	a.read(store, job.ID)

	var stop atomic.Bool
	var steady, burst sync.WaitGroup
	defer steady.Wait()
	defer stop.Store(true)
	for range 100 {
		steady.Go(func() {
			for !stop.Load() {
				if _, err := store.Job(t.Context(), job.ID); err != nil {
					t.Errorf("a steady caller: %v", err)
					return
				}
			}
		})
	}
	_, release := p.hold("HGETALL") // so that all calls of the burst are under way at once
	defer burst.Wait()
	defer release()
	for range 3 << ringScale {
		burst.Go(func() {
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			if _, err := store.Job(ctx, job.ID); err != nil {
				t.Errorf("a call of the burst: %v", err)
			}
		})
	}
	until(t, "calls wait for the direct ones to end", func() bool {
		store.gate.mu.Lock()
		defer store.gate.mu.Unlock()
		return store.gate.waiting > directLimit
	})
	release()
	burst.Wait()
}

// Close ends calls that wait for their answers, and returns only after they have ended.
func TestCloseEndsDirectCalls(t *testing.T) {
	a := newArea(t)
	p := newProxy(t, a.url)
	store := a.open(p.url)
	job := a.add(store)
	a.read(store, job.ID)
	arrived, release := p.hold("HGETALL")
	defer release()
	errs := make(chan error, 10)
	for range cap(errs) {
		go func() {
			_, err := store.Job(t.Context(), job.ID)
			errs <- err
		}()
	}
	<-arrived
	a.ok(store.Close())
	for range cap(errs) {
		a.is(<-errs, exyron.ErrStoreClosed)
	}
}
