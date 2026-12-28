package redisstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	exyron "github.com/DragonUncaged/exyron-go"
	"github.com/DragonUncaged/exyron-go/internal/ulid"
)

// looks changes how often the store looks at the jobs that are waited for. With never, only what
// Redis tells it can end a wait.
func looks(d time.Duration) Option { return func(s *settings) { s.endsEvery = d } }

const never = time.Hour

// jobCall is a call of JobWait in a goroutine of its own.
type jobCall struct {
	area
	done chan struct{}
	job  *exyron.Job
	err  error
}

func (a area) await(ctx context.Context, store *Store, id string) *jobCall {
	c := &jobCall{area: a, done: make(chan struct{})}
	go func() {
		defer close(c.done)
		c.job, c.err = store.JobWait(ctx, id)
	}()
	return c
}

func (c *jobCall) ends() {
	c.Helper()
	select {
	case <-c.done:
	case <-time.After(10 * time.Second):
		c.Fatal("JobWait still waits")
	}
}

// gets checks that the call returns this job with its result.
func (c *jobCall) gets(id, result string) {
	c.Helper()
	c.ends()
	c.ok(c.err)
	if c.job.ID != id || c.job.Status != exyron.StatusCompleted || string(c.job.Result) != result {
		c.Fatalf("JobWait returned the %s job %s with the result %s, want %s with %s", c.job.Status, c.job.ID, c.job.Result, id, result)
	}
}

func (c *jobCall) fails(want error) {
	c.Helper()
	c.ends()
	if c.is(c.err, want); c.job != nil {
		c.Fatal("JobWait returned a job with its error")
	}
}

// waits checks that the call has not returned.
func (c *jobCall) waits() {
	c.Helper()
	select {
	case <-c.done:
		c.Fatalf("JobWait returned %+v, %v", c.job, c.err)
	default:
	}
}

// complete ends the only job that is ready.
func (a area) complete(store *Store, result string) {
	a.Helper()
	a.ok(store.Complete(a.Context(), a.claim(store), json.RawMessage(result)))
}

// listeners returns how many connections listen to what happens in a queue.
func (a area) listeners(queue string) int64 {
	a.Helper()
	reply, err := a.do("PUBSUB", "NUMSUB", a.prefix+":"+queue+":events").ToArray()
	a.ok(err)
	n, err := reply[1].AsInt64()
	a.ok(err)
	return n
}

func (a area) heard(queue string, want int64) {
	a.Helper()
	until(a.T, fmt.Sprintf("%d connections listen to the queue %s", want, queue), func() bool { return a.listeners(queue) == want })
}

// A message ends the wait, and one connection is enough for all of them.
func TestJobWaitHears(t *testing.T) {
	a := newArea(t)
	p := newProxy(t, a.url)
	store, direct := a.open(p.url, looks(never)), a.open("")
	for i := range 20 {
		job := a.add(direct)
		call := a.await(t.Context(), store, job.ID)
		a.heard("work", 1)
		a.complete(direct, strconv.Itoa(i))
		call.gets(job.ID, strconv.Itoa(i))
	}
	job := a.add(direct)
	call := a.await(t.Context(), store, job.ID)
	a.ok(direct.Fail(t.Context(), a.claim(direct), exyron.Failure{Status: exyron.StatusDead, Err: errors.New("no")}))
	if call.ends(); call.err != nil || call.job.Status != exyron.StatusDead || call.job.Error.Message != "no" {
		t.Errorf("for a dead job JobWait returned %+v, %v", call.job, call.err)
	}
	if n := p.opened.Load(); n != 2 {
		t.Errorf("the store has made %d connections, want 2", n)
	}
}

// Nobody listens yet when the job ends, so the message is lost.
func TestJobThatEndsBeforeListening(t *testing.T) {
	a := newArea(t)
	p := newProxy(t, a.url)
	store, direct := a.open(p.url, looks(never)), a.open("")
	arrived, release := p.hold("SUBSCRIBE")
	defer release()
	job := a.add(direct)
	call := a.await(t.Context(), store, job.ID)
	select {
	case <-arrived:
	case <-time.After(10 * time.Second):
		t.Fatal("the store does not listen")
	}
	a.complete(direct, "1")
	time.Sleep(50 * time.Millisecond)
	call.waits()
	release()
	call.gets(job.ID, "1")
}

func TestJobThatEndsWhileServerIsAway(t *testing.T) {
	a := newArea(t)
	p := newProxy(t, a.url)
	store, direct := a.open(p.url), a.open("")
	job := a.add(direct)
	call := a.await(t.Context(), store, job.ID)
	a.heard("work", 1)
	p.away.Store(true)
	p.drop()
	a.complete(direct, "1")
	before := p.opened.Load()
	late := a.add(direct)
	second := a.await(t.Context(), store, late.ID) // begins while there is no server
	time.Sleep(2500 * time.Millisecond)
	call.waits()
	second.waits()
	if tries := p.opened.Load() - before; tries < 1 || tries > 30 {
		t.Errorf("there were %d connections in 2.5 seconds", tries)
	}
	p.away.Store(false)
	call.gets(job.ID, "1")
	a.heard("work", 1) // again
	second.waits()
	a.complete(direct, "2")
	second.gets(late.ID, "2")
}

func TestCutJobWait(t *testing.T) {
	for _, command := range []string{"HGETALL", "SUBSCRIBE", "HGET"} {
		t.Run(command, func(t *testing.T) {
			eachCut(t, func(t *testing.T, l lossy, ran bool) {
				job := l.add(l.direct)
				l.proxy.cut(command, ran)
				call := l.await(t.Context(), l.store, job.ID)
				until(t, "the command is sent", l.proxy.wasCut)
				l.heard("work", 1)
				l.complete(l.direct, "1")
				call.gets(job.ID, "1")
			})
		})
	}
}

// If Redis does not let the store listen, it finds out by itself.
func TestServerWithoutSubscribe(t *testing.T) {
	a := newArea(t)
	user := "test-" + ulid.New()
	const password = "wait"
	a.do("ACL", "SETUSER", user, "on", ">"+password, "~*", "+@all", "-subscribe")
	t.Cleanup(func() { a.do("ACL", "DELUSER", user) })
	address, err := url.Parse(a.url)
	a.ok(err)
	address.User = url.UserPassword(user, password)
	store, direct := a.open(address.String()), a.open("")
	for i := range 2 {
		job := a.add(direct)
		call := a.await(t.Context(), store, job.ID)
		time.Sleep(1200 * time.Millisecond)
		call.waits()
		a.complete(direct, strconv.Itoa(i))
		began := time.Now()
		call.gets(job.ID, strconv.Itoa(i))
		if took := time.Since(began); took > 3*time.Second {
			t.Errorf("it took %v to see the end", took)
		}
	}
	a.heard("work", 0)
}

func TestRecordThatGoesAway(t *testing.T) {
	a := newArea(t)
	store := a.open("", looks(20*time.Millisecond))
	job := a.add(store)
	call := a.await(t.Context(), store, job.ID)
	a.heard("work", 1)
	call.waits()
	a.do("DEL", store.names.job(job.ID))
	call.fails(exyron.ErrJobNotFound)

	// What another try cannot change is an error at once.
	job = a.add(store)
	call = a.await(t.Context(), store, job.ID)
	a.do("DEL", store.names.job(job.ID))
	a.do("SET", store.names.job(job.ID), "x")
	call.ends()
	if call.err == nil || call.job != nil {
		t.Errorf("for a key that is no job JobWait returned %+v, %v", call.job, call.err)
	}
}

// The store listens only to the queues of jobs that somebody waits for.
func TestQueuesThatAreHeard(t *testing.T) {
	a := newArea(t)
	store := a.open("", looks(20*time.Millisecond))
	jobs := map[string]*exyron.Job{}
	for _, queue := range []string{"first", "second"} {
		jobs[queue] = newJob()
		jobs[queue].Queue = queue
		a.ok(store.Enqueue(t.Context(), jobs[queue]))
	}
	first := a.await(t.Context(), store, jobs["first"].ID)
	for range 3 {
		ctx, cancel := context.WithCancel(t.Context())
		second := a.await(ctx, store, jobs["second"].ID)
		a.heard("first", 1)
		a.heard("second", 1)
		cancel()
		second.fails(context.Canceled)
		a.heard("second", 0)
	}
	first.waits()
	a.heard("first", 1)
	ctx, cancel := context.WithTimeout(t.Context(), time.Millisecond)
	defer cancel()
	_, err := store.JobWait(ctx, jobs["first"].ID)
	a.is(err, context.DeadlineExceeded)
	first.waits() // The other call for the same job goes on.
}

// used returns how often the server has run a command.
func (a area) used(command string) int {
	a.Helper()
	info, err := a.do("INFO", "commandstats").ToString()
	a.ok(err)
	_, after, _ := strings.Cut(info, "cmdstat_"+command+":calls=")
	count, _, _ := strings.Cut(after, ",")
	n, err := strconv.Atoi(count)
	a.ok(err)
	return n
}

func TestThousandCalls(t *testing.T) {
	const calls = 1000
	a := newArea(t)
	p := newProxy(t, a.url)
	store, direct := a.open(p.url), a.open("")
	client, err := exyron.NewClient(store, exyron.ClientConfig{})
	a.ok(err)
	task := exyron.NewTask[int, int]("work")
	a.add(direct)
	a.complete(direct, "0") // Now all connections of the test are up, and every command was used.
	_, err = store.JobWait(t.Context(), a.keys()[0])
	a.is(err, exyron.ErrJobNotFound)
	before := runtime.NumGoroutine()

	var running sync.WaitGroup
	for in := range calls {
		running.Go(func() {
			if out, err := task.Call(t.Context(), client, in); err != nil || out != 2*in {
				t.Errorf("the call with %d returned %d, %v", in, out, err)
			}
		})
	}
	until(t, "every call waits", func() bool {
		store.ends.mu.Lock()
		defer store.ends.mu.Unlock()
		known := 0
		for _, job := range store.ends.jobs {
			if job.queue != "" {
				known++
			}
		}
		return known == calls
	})
	a.heard("work", 1)
	time.Sleep(500 * time.Millisecond)
	read, asked := a.used("hgetall"), a.used("hget")
	const seconds = 3
	time.Sleep(seconds * time.Second)
	if n := a.used("hgetall") - read; n > 0 {
		t.Errorf("%d jobs were read again", n)
	}
	if n := a.used("hget") - asked; n < calls || n > (seconds+1)*calls {
		t.Errorf("%d calls made %d questions in %d seconds", calls, n, seconds)
	}
	if n := runtime.NumGoroutine() - before; n > calls+30 {
		t.Errorf("%d calls need %d goroutines", calls, n)
	}
	if n := p.opened.Load(); n != 2 {
		t.Errorf("the store has made %d connections, want 2", n)
	}

	began := time.Now()
	for done := 0; done < calls; {
		claims, err := direct.Claim(t.Context(), "work", 100)
		a.ok(err)
		for _, claim := range claims {
			var in int
			a.ok(json.Unmarshal(claim.Job.Payload, &in))
			a.ok(direct.Complete(t.Context(), claim, json.RawMessage(strconv.Itoa(2*in))))
		}
		done += len(claims)
	}
	running.Wait()
	t.Logf("%d calls ended after %v", calls, time.Since(began))
	until(t, "nothing is left", func() bool { return runtime.NumGoroutine() <= before && a.listeners("work") == 0 })
	store.ends.mu.Lock()
	defer store.ends.mu.Unlock()
	if len(store.ends.jobs) > 0 || store.ends.watch != nil {
		t.Error("the store still keeps something about the calls")
	}
}

func TestCloseDuringJobWait(t *testing.T) {
	a := newArea(t)
	direct := a.open("")
	job, other := a.add(direct), newJob()
	other.Queue = "other"
	a.ok(direct.Enqueue(t.Context(), other))
	a.heard("work", 0)
	before := runtime.NumGoroutine()
	for range 3 {
		store, err := Open(t.Context(), a.url, KeyPrefix(a.prefix))
		a.ok(err)
		var calls []*jobCall
		for _, id := range []string{job.ID, job.ID, other.ID} {
			calls = append(calls, a.await(t.Context(), store, id))
		}
		a.heard("work", 1)
		a.heard("other", 1)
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
}

// Redis takes the connections and does not answer.
func TestJobWaitWithoutAnswer(t *testing.T) {
	a := newArea(t)
	p := newProxy(t, a.url)
	store := a.open(p.url)
	job := a.add(store)
	p.silent.Store(true)
	p.drop()
	ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
	defer cancel()
	began := time.Now()
	a.await(ctx, store, job.ID).fails(context.DeadlineExceeded)
	if took := time.Since(began); took > 2*time.Second {
		t.Errorf("the call returned after %v", took)
	}
	call := a.await(t.Context(), store, job.ID)
	time.Sleep(100 * time.Millisecond)
	call.waits()
	began = time.Now()
	a.ok(store.Close())
	if took := time.Since(began); took > 5*time.Second {
		t.Errorf("Close took %v", took)
	}
	call.fails(exyron.ErrStoreClosed)
}
