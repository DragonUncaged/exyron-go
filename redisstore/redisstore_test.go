package redisstore

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/url"
	"os"
	"reflect"
	"runtime"
	"strings"
	"testing"
	"time"

	exyron "github.com/DragonUncaged/exyron-go"
	"github.com/DragonUncaged/exyron-go/internal/format"
	"github.com/DragonUncaged/exyron-go/storagetest"
)

// spoiled is a store whose stored jobs can be broken, see storagetest.Spoiler.
type spoiled struct {
	*Store
	area area
}

func (s spoiled) Spoil(ctx context.Context, id string) error {
	redis := s.area.redis
	return redis.Do(ctx, redis.B().Hset().Key(s.names.job(id)).FieldValue().FieldValue("payload", "{broken").Build()).Error()
}

func TestStorage(t *testing.T) {
	a := newArea(t)
	storagetest.Run(t, func(t *testing.T) exyron.Storage {
		store, err := Open(t.Context(), a.url, KeyPrefix(a.prefix))
		if err != nil {
			t.Fatal(err)
		}
		return spoiled{Store: store, area: a}
	})
}

func TestWorker(t *testing.T) {
	a := newArea(t)
	store := a.open("")
	const jobs = 50
	for range jobs {
		a.add(store)
	}
	ctx, stop := context.WithTimeout(t.Context(), 30*time.Second)
	defer stop()
	completed := make(chan string, jobs)
	worker, err := exyron.NewWorker(store, exyron.WorkerConfig{
		Queues: map[string]int{"work": 5},
		OnEvent: func(event exyron.Event) {
			if done, ok := event.(exyron.JobCompleted); ok {
				if completed <- done.ID; len(completed) == jobs {
					stop()
				}
			}
		},
	})
	a.ok(err)
	a.ok(worker.Handle("work", func(_ context.Context, job *exyron.Job) (json.RawMessage, error) {
		return job.Payload, nil
	}))
	a.ok(worker.Run(ctx))
	if len(completed) != jobs {
		t.Errorf("%d jobs were completed, want %d", len(completed), jobs)
	}
}

// Jobs with and without a time, of several queues and more than one batch, are all sent together.
func TestEnqueueMany(t *testing.T) {
	a := newArea(t)
	store := a.open("")
	a.do("SCRIPT", "FLUSH")
	var jobs []*exyron.Job
	want := map[string][]string{}
	for i := range batchSize + 100 {
		for _, queue := range []string{"one", "two"} {
			job := newJob()
			job.Queue = queue
			if i%100 == 7 {
				job.RunAt = time.Now().Add(-time.Hour) // It is due, and arrives between the others.
			}
			jobs = append(jobs, job)
			want[queue] = append(want[queue], job.ID)
		}
	}
	a.ok(store.Enqueue(t.Context(), jobs...))
	for queue, ids := range want {
		claims, err := store.Claim(t.Context(), queue, len(jobs))
		a.ok(err)
		var got []string
		for _, claim := range claims {
			got = append(got, claim.Job.ID)
		}
		if !reflect.DeepEqual(got, ids) {
			t.Errorf("the %d jobs of queue %s left in another order than the %d that were added", len(got), queue, len(ids))
		}
	}
	names, err := a.do("SMEMBERS", a.prefix+":queues").AsStrSlice()
	if a.ok(err); len(names) != 2 {
		t.Errorf("the registered queues are %q", names)
	}
}

// A taken id does not keep the other jobs out, also when the call is sent in more than one part.
func TestTakenIDAmongMany(t *testing.T) {
	a := newArea(t)
	store := a.open("")
	jobs := []*exyron.Job{a.add(store)}
	for range groupSize + 1 {
		job := newJob()
		job.RunAt = time.Now().Add(time.Hour) // Each job with a time is a batch of its own.
		jobs = append(jobs, job)
	}
	a.is(store.Enqueue(t.Context(), jobs...), exyron.ErrJobExists)
	n, err := a.do("ZCARD", store.names.scheduled).ToInt64()
	if a.ok(err); n != groupSize+1 {
		t.Errorf("%d jobs are scheduled, want %d", n, groupSize+1)
	}
}

func TestIDTwiceInOneCall(t *testing.T) {
	a := newArea(t)
	store := a.open("")
	job, other := newJob(), newJob()
	a.is(store.Enqueue(t.Context(), job, other, job), exyron.ErrJobExists)
	_, err := store.Job(t.Context(), other.ID)
	a.is(err, exyron.ErrJobNotFound)
}

// Redis forgets all scripts when it restarts.
func TestForgottenScripts(t *testing.T) {
	a := newArea(t)
	store := a.open("")
	ctx := t.Context()
	forget := func() { a.do("SCRIPT", "FLUSH") }

	forget()
	job := a.add(store)
	forget()
	claim := a.claim(store)
	forget()
	if lost, err := store.Confirm(ctx, []exyron.Claim{claim}); err != nil || len(lost) > 0 {
		t.Errorf("Confirm returned %q, %v", lost, err)
	}
	forget()
	if ids, err := store.Release(ctx, []exyron.Claim{claim}, false); err != nil || len(ids) != 1 {
		t.Errorf("Release returned %q, %v", ids, err)
	}
	a.claim(store)
	forget()
	if ids, err := store.Recover(ctx, "work", 0); err != nil || len(ids) != 1 {
		t.Errorf("Recover returned %q, %v", ids, err)
	}
	claim = a.claim(store)
	forget()
	a.ok(store.Fail(ctx, claim, exyron.Failure{Status: exyron.StatusPending}))
	claim = a.claim(store)
	forget()
	a.ok(store.Complete(ctx, claim, nil))
	if got := a.read(store, job.ID).Status; got != exyron.StatusCompleted {
		t.Errorf("the job is %q", got)
	}

	a.add(store)
	claim = a.claim(store)
	waiting := a.add(store)
	forget()
	next, err := store.CompleteAndClaim(ctx, claim, nil, "work")
	if a.ok(err); next == nil || next.Job.ID != waiting.ID {
		t.Errorf("CompleteAndClaim returned %v", next)
	}

	forget()
	later := newJob()
	later.RunAt = time.Now().Add(100 * time.Millisecond)
	a.ok(store.Enqueue(ctx, later))
	until(t, "the job is promoted", func() bool {
		forget()
		n, _, err := store.Promote(ctx, 10)
		a.ok(err)
		return n == 1
	})
}

// Each case of the test data is a job as the Node version has stored it.
func TestJobsStoredByNode(t *testing.T) {
	data, err := os.ReadFile("../spec/vectors/jobs.json")
	if err != nil {
		t.Fatal(err)
	}
	var cases []struct {
		Name   string
		Stored struct{ Redis map[string]string }
	}
	if err := json.Unmarshal(data, &cases); err != nil || len(cases) == 0 {
		t.Fatalf("jobs.json has %d cases: %v", len(cases), err)
	}
	for _, c := range cases {
		t.Run(c.Name, func(t *testing.T) {
			a := newArea(t)
			store := a.open("")
			hash := c.Stored.Redis
			id, queue := hash["id"], hash["queue"]
			command := []string{"HSET", store.names.job(id)}
			for name, value := range hash {
				command = append(command, name, value)
			}
			a.do(command...)
			// How a hash is read is tested where format.Decode is.
			want := format.Decode(hash)
			if got := a.read(store, id); !reflect.DeepEqual(got, want) {
				t.Errorf("the job reads as\n%+v\nwant\n%+v", got, want)
			}
			if hash["status"] != "pending" || hash["_scheduled_member"] != "" {
				return
			}

			a.do("ZADD", store.names.of(queue).priority, "0", hash["_arrival"]+":"+id)
			claims, err := store.Claim(t.Context(), queue, 1)
			if a.ok(err); len(claims) != 1 {
				t.Fatalf("Claim returned %d jobs", len(claims))
			}
			got := claims[0].Job
			if got.Status != exyron.StatusActive || got.StartedAt.IsZero() {
				t.Errorf("the claimed job is %q since %v", got.Status, got.StartedAt)
			}
			got.Status, got.StartedAt = want.Status, want.StartedAt
			if !reflect.DeepEqual(got, want) {
				t.Errorf("the claimed job is\n%+v\nwant\n%+v", got, want)
			}
			a.ok(store.Complete(t.Context(), claims[0], json.RawMessage("[1]")))
			if got := a.read(store, id); got.Status != exyron.StatusCompleted || string(got.Result) != "[1]" {
				t.Errorf("the job is %q with the result %s", got.Status, got.Result)
			}
		})
	}
}

// A job that cannot be read goes to the dead letters with the text that Node stores.
func TestUnreadableJob(t *testing.T) {
	a := newArea(t)
	store := a.open("")
	job := a.add(store)
	a.do("HDEL", store.names.job(job.ID), "payload")
	if claims, err := store.Claim(t.Context(), "work", 1); err != nil || len(claims) > 0 {
		t.Fatalf("Claim returned %v, %v", claims, err)
	}
	got := a.read(store, job.ID)
	if got.Status != exyron.StatusDead || got.Error == nil || got.Error.Message != "The stored payload is missing" {
		t.Errorf("the job is %q with the error %+v", got.Status, got.Error)
	}
}

func TestNoGoroutineIsLeft(t *testing.T) {
	a := newArea(t)
	a.add(a.open("")) // The connections of the test itself are up now.
	before := runtime.NumGoroutine()
	for range 5 {
		store, err := Open(t.Context(), a.url, KeyPrefix(a.prefix))
		a.ok(err)
		a.add(store)
		a.ok(store.Close())
		a.is(store.Enqueue(t.Context(), newJob()), exyron.ErrStoreClosed)
	}
	until(t, "every goroutine has ended", func() bool { return runtime.NumGoroutine() <= before })
}

func TestCheckServer(t *testing.T) {
	for info, want := range map[string]string{
		"# Server\r\nredis_version:6.0.6\r\nredis_mode:standalone\r\n":  "",
		"# Server\r\nredis_version:8.12.2\r\nredis_mode:standalone\r\n": "",
		"redis_version:7.0\r\n":                             "",
		"redis_version:6.0.5\r\nredis_mode:standalone\r\n":  "the server is Redis 6.0.5, which is too old",
		"redis_version:5.0.14\r\nredis_mode:standalone\r\n": "the server is Redis 5.0.14, which is too old",
		"redis_version:8.0.0\r\nredis_mode:cluster\r\n":     "the server is part of a Redis Cluster",
		"": "the server does not say which version",
	} {
		err := checkServer(info)
		if (err == nil) != (want == "") || (err != nil && !strings.Contains(err.Error(), want)) {
			t.Errorf("for %q the error is %v, want %q", info, err, want)
		}
	}
}

func TestURLs(t *testing.T) {
	const secret = "12secret"
	for address, want := range map[string]string{
		"redis://:" + secret + "/x@localhost:1":                                                          "cannot be read",
		"redis://:" + secret + "#x@localhost:1":                                                          "cannot be read",
		"redis://:12?" + secret + "@localhost:1":                                                         "cannot be read",
		"redis://:12/" + secret + "@localhost:1":                                                         "cannot be read",
		"redis://user:" + secret + "%zz@localhost:1":                                                     "cannot be read",
		"http://user:" + secret + "@localhost:1":                                                         "cannot be read",
		"redis://user:" + secret + "@localhost:1/first":                                                  "cannot be read",
		"redis://user:" + secret + "@localhost:1?addr=localhost:2":                                       "more than one server",
		"redis://user:" + secret + "@localhost:1?master_set=main":                                        "a sentinel",
		(&url.URL{Scheme: "redis", User: url.UserPassword("u", secret+"/@")}).String() + "localhost:1/x": "cannot be read",
	} {
		_, err := Open(t.Context(), address)
		if err == nil || !strings.Contains(err.Error(), want) || strings.Contains(err.Error(), "secret") {
			t.Errorf("for %q the error is %v, want one with %q and without the password", address, err, want)
		}
	}
}

func TestRefusedPassword(t *testing.T) {
	a := newArea(t)
	const secret = "a secret/with@signs"
	u, err := url.Parse(a.url)
	a.ok(err)
	u.User = url.UserPassword("nobody", secret)
	_, err = Open(t.Context(), u.String())
	if err == nil || !strings.Contains(err.Error(), "WRONGPASS") || strings.Contains(err.Error(), "secret") {
		t.Errorf("the error is %v", err)
	}
}

// An old server that does not know a command repeats it in its error, and the first command has the
// password in it.
func TestServerThatRepeatsThePassword(t *testing.T) {
	const secret = "hunter2"
	listener := listen(t)
	defer func() { _ = listener.Close() }()
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go func() {
				defer func() { _ = conn.Close() }()
				// Each command starts with a line that says how many texts it has, such as *3. The driver
				// panics when it gets more answers than it has sent commands.
				for lines := bufio.NewScanner(conn); lines.Scan(); {
					if strings.HasPrefix(lines.Text(), "*") {
						_, _ = io.WriteString(conn, "-ERR what is "+secret+"?\r\n")
					}
				}
			}()
		}
	}()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	_, err := Open(ctx, "redis://user:"+secret+"@"+listener.Addr().String())
	if err == nil || !strings.Contains(err.Error(), "what is xxxxx?") {
		t.Fatalf("the error is %v", err)
	}
	for ; err != nil; err = errors.Unwrap(err) {
		if strings.Contains(err.Error(), secret) {
			t.Errorf("the password is in %q", err)
		}
	}
}

func TestNoServer(t *testing.T) {
	listener := listen(t)
	address := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	_, err := Open(t.Context(), "redis://"+address)
	if cause, ok := errors.AsType[*net.OpError](err); !ok || cause.Op != "dial" {
		t.Errorf("the error is %v, want one that wraps its cause", err)
	}
}

// A server that accepts a connection and then says nothing must not hold a call for longer than its
// context lasts.
func TestSilentServer(t *testing.T) {
	quickly := func(t *testing.T, call func(context.Context) error) {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
		defer cancel()
		began := time.Now()
		if err := call(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("the error is %v, want that of the context", err)
		}
		if took := time.Since(began); took > 2*time.Second {
			t.Errorf("the call took %v", took)
		}
	}
	a := newArea(t)
	p := newProxy(t, a.url)
	store := a.open(p.url)
	p.silent.Store(true)
	p.drop()
	quickly(t, func(ctx context.Context) error {
		_, err := Open(ctx, p.url)
		return err
	})
	// The first one makes the connection that the second one waits for.
	first := make(chan error, 1)
	go func() { first <- store.Enqueue(t.Context(), newJob()) }()
	time.Sleep(20 * time.Millisecond)
	quickly(t, func(ctx context.Context) error { return store.Enqueue(ctx, newJob()) })
	a.ok(store.Close())
	a.is(<-first, exyron.ErrStoreClosed)
}
