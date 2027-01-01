package redisstore

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	exyron "github.com/DragonUncaged/exyron-go"
	"github.com/DragonUncaged/exyron-go/internal/ulid"
)

// waitingCall is a call of ClaimWait in a goroutine of its own.
type waitingCall struct {
	area
	done   chan struct{}
	cancel func() // set by popped
	claims []exyron.Claim
	err    error
}

func (a area) wait(ctx context.Context, store *Store, queue string) *waitingCall {
	w := &waitingCall{area: a, done: make(chan struct{})}
	go func() {
		defer close(w.done)
		w.claims, w.err = store.ClaimWait(ctx, queue, 5)
	}()
	return w
}

func (w *waitingCall) ends() {
	w.Helper()
	select {
	case <-w.done:
	case <-time.After(10 * time.Second):
		w.Fatal("ClaimWait still waits")
	}
}

// gets checks that the call returns this job, and completes it.
func (w *waitingCall) gets(store *Store, job *exyron.Job) {
	w.Helper()
	w.ends()
	w.ok(w.err)
	if len(w.claims) != 1 || w.claims[0].Job.ID != job.ID || w.claims[0].Job.Attempt != 1 {
		w.Fatalf("ClaimWait returned %d jobs, want the first attempt of %s", len(w.claims), job.ID)
	}
	w.ok(store.Complete(context.WithoutCancel(w.Context()), w.claims[0], nil))
}

// fails checks that the call returns an error and no job.
func (w *waitingCall) fails(want error) {
	w.Helper()
	w.ends()
	if w.is(w.err, want); len(w.claims) > 0 {
		w.Fatalf("ClaimWait returned %d jobs with its error", len(w.claims))
	}
}

// blocked waits until Redis blocks this many connections.
func (a area) blocked(want int) {
	a.Helper()
	until(a.T, fmt.Sprintf("%d connections are blocked", want), func() bool {
		list, err := a.do("CLIENT", "LIST").ToString()
		a.ok(err)
		n := 0
		for client := range strings.Lines(list) {
			_, flags, _ := strings.Cut(client, " flags=")
			flags, _, _ = strings.Cut(flags, " ")
			if strings.Contains(flags, "b") && strings.Contains(client, " cmd=brpoplpush") {
				n++
			}
		}
		return n == want
	})
}

// parked returns how many ids Redis has popped that nobody has claimed yet.
func (a area) parked(store *Store) int64 {
	a.Helper()
	n, err := a.do("LLEN", store.names.of("work").processing).ToInt64()
	a.ok(err)
	return n
}

func TestCutWait(t *testing.T) {
	eachCut(t, func(t *testing.T, l lossy, ran bool) {
		l.proxy.cut("BRPOPLPUSH", ran)
		call := l.wait(t.Context(), l.store, "work")
		if ran {
			l.blocked(1)
		}
		until(t, "the command is sent", l.proxy.wasCut)
		job := l.add(l.direct)
		if ran {
			// The answer is lost, and the id is where Redis has put it. Any program puts it back.
			until(t, "the id is popped", func() bool { return l.parked(l.direct) == 1 })
			recovered, err := l.direct.Recover(t.Context(), "work", time.Minute)
			if l.ok(err); len(recovered) != 1 || recovered[0] != job.ID {
				t.Errorf("Recover returned %q, want %q", recovered, job.ID)
			}
		}
		call.gets(l.store, job)
	})
}

func TestCutWaitWhileItIsPrepared(t *testing.T) {
	for _, command := range []string{"ID", "UNBLOCK"} {
		t.Run(command, func(t *testing.T) {
			eachCut(t, func(t *testing.T, l lossy, ran bool) {
				l.proxy.cut(command, ran)
				call := l.wait(t.Context(), l.store, "work")
				until(t, "the command is sent", l.proxy.wasCut)
				l.blocked(1)
				call.gets(l.store, l.add(l.direct))
			})
		})
	}
}

// Redis has popped the id. Whether it has run the script or not, the call returns the job, and does
// not leave it for the next call of Recover.
func TestCutActivate(t *testing.T) {
	eachCut(t, func(t *testing.T, l lossy, ran bool) {
		l.proxy.cut(l.store.scripts.activateJob.sha, ran)
		call := l.wait(t.Context(), l.store, "work")
		l.blocked(1)
		call.gets(l.store, l.add(l.direct))
		if !l.proxy.wasCut() {
			t.Error("the connection was not cut")
		}
		if n := l.parked(l.direct); n != 0 {
			t.Errorf("%d ids are left in the processing list", n)
		}
	})
}

func TestCutLook(t *testing.T) {
	eachCut(t, func(t *testing.T, l lossy, ran bool) {
		l.proxy.cut(l.store.scripts.lookForJobs.sha, ran)
		call := l.wait(t.Context(), l.store, "work")
		until(t, "the look is sent", l.proxy.wasCut)
		job := newJob()
		job.Priority = 1 // Only a look sees it.
		l.ok(l.direct.Enqueue(t.Context(), job))
		call.gets(l.store, job)
	})
}

// A worker goes on when Redis is back, and does not ask all the time until then.
func TestWorkerWhileServerIsAway(t *testing.T) {
	a := newArea(t)
	p := newProxy(t, a.url)
	direct := a.open("")
	ran := make(chan string, 1)
	var failures atomic.Int64
	worker, err := exyron.NewWorker(a.open(p.url), exyron.WorkerConfig{
		Queues: map[string]int{"work": 1},
		OnEvent: func(event exyron.Event) {
			switch event := event.(type) {
			case exyron.JobCompleted:
				ran <- event.ID
			case exyron.StoreFailed:
				failures.Add(1)
			}
		},
	})
	a.ok(err)
	a.ok(worker.Handle("work", func(context.Context, *exyron.Job) (json.RawMessage, error) { return nil, nil }))
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	ended := make(chan error, 1)
	go func() { ended <- worker.Run(ctx) }()

	a.blocked(1)
	before := p.opened.Load()
	p.away.Store(true)
	p.drop()
	time.Sleep(2 * time.Second)
	// It makes four kinds of calls, and pauses for longer and longer after each that fails.
	if tries := p.opened.Load() - before; tries < 2 || tries > 100 {
		t.Errorf("there were %d connections in 2 seconds", tries)
	}
	if failures.Load() == 0 {
		t.Error("the worker has reported no failure")
	}
	p.away.Store(false)
	a.blocked(1)
	job := a.add(direct)
	select {
	case id := <-ran:
		if id != job.ID {
			t.Errorf("the worker ran %s, want %s", id, job.ID)
		}
	case <-time.After(10 * time.Second):
		t.Error("the job was not run")
	}
	stop()
	a.ok(<-ended)
}

// A server can forbid the command that ends a wait, or the one that tells the id it needs.
func TestServerWithoutUnblock(t *testing.T) {
	for name, rights := range map[string][]string{
		"no CLIENT":         {"-client"},
		"no CLIENT UNBLOCK": {"-client", "+client|id"},
	} {
		t.Run(name, func(t *testing.T) {
			a := newArea(t)
			user := "test-" + ulid.New()
			const password = "wait"
			a.do(append([]string{"ACL", "SETUSER", user, "on", ">" + password, "~*", "+@all"}, rights...)...)
			t.Cleanup(func() { a.do("ACL", "DELUSER", user) })
			address, err := url.Parse(a.url)
			a.ok(err)
			address.User = url.UserPassword(user, password)
			store, direct := a.open(address.String()), a.open("")

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			call := a.wait(ctx, store, "work")
			a.blocked(1)
			cancel()
			began := time.Now()
			call.fails(context.Canceled)
			if took := time.Since(began); took > 1800*time.Millisecond {
				t.Errorf("the wait ended after %v", took)
			}
			a.add(direct)
			a.ok(direct.Complete(t.Context(), a.claim(direct), nil)) // Nobody has taken it.

			call = a.wait(t.Context(), store, "work")
			a.blocked(1)
			call.gets(direct, a.add(direct)) // Redis 7 does not let this user publish, as a script does then.

			call = a.wait(t.Context(), store, "work")
			a.blocked(1)
			job := newJob()
			job.Priority = 1
			a.ok(direct.Enqueue(t.Context(), job))
			call.gets(direct, job)

			call = a.wait(t.Context(), store, "work")
			a.blocked(1)
			a.ok(store.Close())
			call.fails(exyron.ErrStoreClosed)
			a.add(direct)
			a.claim(direct)
		})
	}
}

func TestOneConnectionForAllCalls(t *testing.T) {
	a := newArea(t)
	p := newProxy(t, a.url)
	store := a.open(p.url)
	for range 30 {
		a.read(store, a.add(store).ID) // The driver could choose a connection by the key.
	}
	if n := p.opened.Load(); n != 1 {
		t.Errorf("the store has made %d connections, want 1", n)
	}
}

// However many queues wait, it takes one connection and one goroutine for each call.
func TestWaitForManyQueues(t *testing.T) {
	a := newArea(t)
	p := newProxy(t, a.url)
	store, direct := a.open(p.url), a.open("")
	first := a.wait(t.Context(), store, "work")
	a.blocked(1)
	time.Sleep(1100 * time.Millisecond) // The goroutine that looks has made its first call.
	goroutines := runtime.NumGoroutine()

	const more = 50
	calls := map[string]*waitingCall{}
	for i := range more {
		queue := fmt.Sprint("queue ", i)
		calls[queue] = a.wait(t.Context(), store, queue)
	}
	until(t, "every call waits", func() bool {
		store.mu.Lock()
		defer store.mu.Unlock()
		return len(store.waits) == more+1
	})
	time.Sleep(50 * time.Millisecond)
	// Now and then a call that is under way has one too.
	if n := runtime.NumGoroutine() - goroutines; n > more+3 {
		t.Errorf("%d more calls need %d goroutines", more, n)
	}
	a.blocked(1)
	if n := p.opened.Load(); n != 2 {
		t.Errorf("the store has made %d connections, want 2", n)
	}

	jobs := map[string]*exyron.Job{}
	for queue := range calls {
		jobs[queue] = newJob()
		jobs[queue].Queue = queue
		a.ok(direct.Enqueue(t.Context(), jobs[queue]))
	}
	began := time.Now()
	for queue, call := range calls {
		call.gets(store, jobs[queue])
	}
	if took := time.Since(began); took > 5*time.Second {
		t.Errorf("it took %v until every queue had its job", took)
	}
	first.gets(store, a.add(direct))
}

func TestCloseDuringWait(t *testing.T) {
	a := newArea(t)
	direct := a.open("")
	a.blocked(0)
	before := runtime.NumGoroutine()
	for range 3 {
		store, err := Open(t.Context(), a.url, KeyPrefix(a.prefix))
		a.ok(err)
		var calls []*waitingCall
		for _, queue := range []string{"work", "work", "other"} {
			calls = append(calls, a.wait(t.Context(), store, queue))
		}
		a.blocked(1)
		began := time.Now()
		a.ok(store.Close())
		if took := time.Since(began); took > time.Second {
			t.Errorf("Close took %v", took)
		}
		for _, call := range calls {
			call.fails(exyron.ErrStoreClosed)
		}
	}
	until(t, "every goroutine has ended", func() bool { return runtime.NumGoroutine() <= before })
	a.add(direct)
	a.claim(direct)
}

// popped starts a call and holds it up where Redis has popped the id of a job, and the call is about
// to claim the job. release lets it go on.
func (a area) popped(direct *Store) (store *Store, call *waitingCall, job *exyron.Job, release func()) {
	a.Helper()
	a.loadAll()
	p := newProxy(a.T, a.url)
	store = a.open(p.url)
	arrived, release := p.hold(store.scripts.activateJob.sha)
	a.Cleanup(release)
	ctx, cancel := context.WithCancel(a.Context())
	a.Cleanup(cancel)
	call = a.wait(ctx, store, "work")
	call.cancel = cancel
	a.blocked(1)
	job = a.add(direct)
	select {
	case <-arrived:
	case <-time.After(10 * time.Second):
		a.Fatal("Redis has not popped the job")
	}
	return store, call, job, release
}

// back checks that a job waits as if nobody had taken it.
func (a area) back(direct *Store, job *exyron.Job) {
	a.Helper()
	if n := a.parked(direct); n != 0 {
		a.Errorf("%d ids are left in the processing list", n)
	}
	if got := a.claim(direct).Job; got.ID != job.ID || got.Attempt != 1 {
		a.Errorf("then the job %q was claimed for attempt %d", got.ID, got.Attempt)
	}
}

func TestContextThatEndsAfterPop(t *testing.T) {
	a := newArea(t)
	store, call, job, release := a.popped(a.open(""))
	call.cancel()
	time.Sleep(20 * time.Millisecond)
	release()
	call.gets(store, job)
}

func TestCloseAfterPop(t *testing.T) {
	a := newArea(t)
	direct := a.open("")
	store, call, job, release := a.popped(direct)
	closed := make(chan error, 1)
	go func() { closed <- store.Close() }()
	until(t, "the store closes", store.isClosed)
	release()
	a.ok(<-closed)
	call.fails(exyron.ErrStoreClosed)
	a.back(direct, job)
}

func TestFormatThatChangesAfterPop(t *testing.T) {
	a := newArea(t)
	direct := a.open("")
	store, call, job, release := a.popped(direct)
	// The connection is held up, so the store cannot read this from Redis yet.
	store.mu.Lock()
	store.mismatch = exyron.ErrFormatMismatch
	store.mu.Unlock()
	release()
	call.fails(exyron.ErrFormatMismatch)
	a.back(direct, job)
}

func TestFormatThatChangesDuringWait(t *testing.T) {
	a := newArea(t)
	store := a.open("", every(10*time.Millisecond))
	calls := []*waitingCall{a.wait(t.Context(), store, "work"), a.wait(t.Context(), store, "other")}
	a.blocked(1)
	a.do("SET", a.prefix+":format", `{"major":2,"minor":0}`)
	for _, call := range calls {
		call.fails(exyron.ErrFormatMismatch)
	}
	a.blocked(0)
	_, err := store.ClaimWait(t.Context(), "work", 1)
	a.is(err, exyron.ErrFormatMismatch)
}

// Redis does not answer the call that has to end the wait.
func TestContextThatEndsWithoutAnswer(t *testing.T) {
	a := newArea(t)
	p := newProxy(t, a.url)
	store := a.open(p.url)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	call := a.wait(ctx, store, "work")
	a.blocked(1)
	arrived, release := p.hold("UNBLOCK")
	defer release()
	cancel()
	<-arrived
	began := time.Now()
	call.fails(context.Canceled)
	if took := time.Since(began); took > grace+time.Second {
		t.Errorf("the call returned after %v", took)
	}
}

// A server that has no more connections to give away still serves the calls of ClaimWait.
func TestNoConnectionToWaitOn(t *testing.T) {
	a := newArea(t)
	store := a.open("")
	store.line.option.InitAddress = []string{"127.0.0.1:1"}
	call := a.wait(t.Context(), store, "work")
	time.Sleep(200 * time.Millisecond)
	select {
	case <-call.done:
		t.Fatalf("ClaimWait returned the error %v", call.err)
	default:
	}
	call.gets(store, a.add(store))
}

// Jobs of a paused queue that are ready stay there in their order while a call waits.
func TestWaitForPausedQueue(t *testing.T) {
	a := newArea(t)
	store := a.open("")
	_, err := store.Pause(t.Context(), "work")
	a.ok(err)
	first, second := a.add(store), a.add(store)
	ctx, cancel := context.WithTimeout(t.Context(), 1500*time.Millisecond)
	defer cancel()
	_, err = store.ClaimWait(ctx, "work", 5)
	a.is(err, context.DeadlineExceeded)
	if n := a.parked(store); n != 0 {
		t.Errorf("%d ids are left in the processing list", n)
	}
	_, err = store.Resume(t.Context(), "work")
	a.ok(err)
	claims, err := store.ClaimWait(t.Context(), "work", 5)
	a.ok(err)
	if len(claims) != 2 || claims[0].Job.ID != first.ID || claims[1].Job.ID != second.ID {
		t.Errorf("ClaimWait returned %d jobs, or in another order", len(claims))
	}
}
