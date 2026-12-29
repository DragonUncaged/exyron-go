package rpc

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	"github.com/DragonUncaged/exyron-go"
	"github.com/DragonUncaged/exyron-go/memstore"
	"github.com/DragonUncaged/exyron-go/rpc/queuev1"
)

// callers returns the callers that the tests sign in, by the token of each.
func callers() map[string]Identity {
	return map[string]Identity{
		"all":    {Name: "all", AllQueues: true, CanEnqueue: true},
		"writer": {Name: "writer", Queues: []string{"mail"}, CanEnqueue: true},
		"reader": {Name: "reader", Queues: []string{"mail"}},
		"other":  {Name: "other", Queues: []string{"bills"}, CanEnqueue: true},
		"nobody": {Name: "nobody"},
	}
}

// as returns the context of a caller that sends a token.
func as(ctx context.Context, token string) context.Context {
	return metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+token)
}

// within returns a context that ends with the test, and after half a minute at the latest, so
// that a call that hangs fails the test and does not stop the others.
func within(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	t.Cleanup(cancel)
	return ctx
}

// mail returns a job for the queue "mail", which the callers "writer" and "reader" may use.
func mail(changes ...func(*queuev1.NewJob)) *queuev1.NewJob {
	job := &queuev1.NewJob{
		Name:        "send",
		PayloadJson: []byte(`{"to":"Ada"}`),
		Options:     &queuev1.EnqueueOptions{Queue: "mail"},
	}
	for _, change := range changes {
		change(job)
	}
	return job
}

// echo is a handler that returns its payload.
func echo(_ context.Context, job *exyron.Job) (json.RawMessage, error) {
	return job.Payload, nil
}

// faulty is the store of a test. It is a store in memory that counts the jobs it is asked to
// add, and whose calls fail, or return a fixed job, once the test says so.
type faulty struct {
	*memstore.Store

	added atomic.Int64 // the jobs that Enqueue was called with

	mu         sync.Mutex
	enqueueErr error
	jobErr     error
	job        *exyron.Job
}

// fail makes Enqueue return one error from now on, and Job and JobWait another. Nil leaves a call
// as it is.
func (f *faulty) fail(enqueue, job error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.enqueueErr, f.jobErr = enqueue, job
}

// hold makes Job and JobWait return this job from now on, whatever ID is asked for.
func (f *faulty) hold(job *exyron.Job) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.job = job
}

func (f *faulty) Enqueue(ctx context.Context, jobs ...*exyron.Job) error {
	f.added.Add(int64(len(jobs)))
	f.mu.Lock()
	err := f.enqueueErr
	f.mu.Unlock()
	if err != nil {
		return err
	}
	return f.Store.Enqueue(ctx, jobs...)
}

// fixed returns what the test wants Job and JobWait to return, if anything.
func (f *faulty) fixed() (job *exyron.Job, ok bool, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	switch {
	case f.jobErr != nil:
		return nil, true, f.jobErr
	case f.job != nil:
		held := *f.job
		return &held, true, nil
	}
	return nil, false, nil
}

func (f *faulty) Job(ctx context.Context, id string) (*exyron.Job, error) {
	if job, ok, err := f.fixed(); ok {
		return job, err
	}
	return f.Store.Job(ctx, id)
}

func (f *faulty) JobWait(ctx context.Context, id string) (*exyron.Job, error) {
	if job, ok, err := f.fixed(); ok {
		return job, err
	}
	return f.Store.JobWait(ctx, id)
}

// polled is a store that cannot wait for a job to end, so that a call has to read its job again
// and again.
type polled struct{ exyron.Storage }

// reported collects what a server tells its OnError.
type reported struct {
	mu   sync.Mutex
	errs []error
}

func (r *reported) add(_ context.Context, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.errs = append(r.errs, err)
}

// has reports whether an error that matches target was reported.
func (r *reported) has(target error) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, err := range r.errs {
		if errors.Is(err, target) {
			return true
		}
	}
	return false
}

func (r *reported) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.errs)
}

// setup says how the server of a test differs from the usual one.
type setup struct {
	change func(*Config)                    // changes the Config
	wrap   func(*faulty) exyron.Storage     // puts another store between the server and the store
	dial   credentials.TransportCredentials // how the client connects; plaintext if nil
	cut    bool                             // Run may return an error, which the test looks at
}

// bench is a server in a test, with a client that is connected to it.
type bench struct {
	t        *testing.T
	store    *faulty
	seen     *reported
	server   *Server
	listener *bufconn.Listener
	conn     *grpc.ClientConn
	client   queuev1.ClientServiceClient
	// stop stops the server and returns what Run returned. Calling it again returns the same.
	stop func() error
}

// start starts a server on a store in memory, with the callers of the tests, and connects a
// client to it.
func start(t *testing.T, change func(*Config)) *bench {
	t.Helper()
	return setup{change: change}.start(t)
}

func (s setup) start(t *testing.T) *bench {
	t.Helper()
	leaks(t)
	b := &bench{t: t, store: &faulty{Store: memstore.New()}, seen: &reported{}}
	t.Cleanup(func() { _ = b.store.Close() })
	var store exyron.Storage = b.store
	if s.wrap != nil {
		store = s.wrap(b.store)
	}
	client, err := exyron.NewClient(store, exyron.ClientConfig{})
	if err != nil {
		t.Fatal(err)
	}
	config := Config{Authenticate: Tokens(callers()), InsecureAllowRemote: true, OnError: b.seen.add}
	if s.change != nil {
		s.change(&config)
	}
	if b.server, err = NewServer(client, config); err != nil {
		t.Fatal(err)
	}
	b.listener = bufconn.Listen(1 << 20)
	b.stop = run(t, b.server, b.listener)
	t.Cleanup(func() {
		if err := b.stop(); err != nil && !s.cut {
			t.Errorf("Run returned %v", err)
		}
	})
	transport := s.dial
	if transport == nil {
		transport = insecure.NewCredentials()
	}
	b.conn = b.connect(transport)
	b.client = queuev1.NewClientServiceClient(b.conn)
	return b
}

// connect returns one more connection to the server, which is closed when the test ends.
func (b *bench) connect(transport credentials.TransportCredentials) *grpc.ClientConn {
	b.t.Helper()
	conn, err := grpc.NewClient("passthrough:///bufconn",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return b.listener.DialContext(ctx) }),
		grpc.WithTransportCredentials(transport))
	if err != nil {
		b.t.Fatal(err)
	}
	b.t.Cleanup(func() { _ = conn.Close() })
	return conn
}

// run runs a server on a listener. The function that it returns stops the server and returns
// what Run returned. The server is stopped when the test ends at the latest.
func run(t *testing.T, server *Server, listener net.Listener) (stop func() error) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	returned := make(chan error, 1)
	go func() { returned <- server.Run(ctx, listener) }()
	var (
		once sync.Once
		err  error
	)
	stop = func() error {
		once.Do(func() {
			cancel()
			err = <-returned
		})
		return err
	}
	t.Cleanup(func() { _ = stop() })
	return stop
}

// work runs a worker for one queue of the store until the test ends.
func (b *bench) work(queue string, handlers map[string]exyron.Handler) {
	b.t.Helper()
	worker, err := exyron.NewWorker(b.store, exyron.WorkerConfig{Queues: map[string]int{queue: 8}, ShutdownTimeout: time.Second})
	if err != nil {
		b.t.Fatal(err)
	}
	for name, handler := range handlers {
		if err := worker.Handle(name, handler); err != nil {
			b.t.Fatal(err)
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	returned := make(chan error, 1)
	go func() { returned <- worker.Run(ctx) }()
	b.t.Cleanup(func() {
		cancel()
		if err := <-returned; err != nil {
			b.t.Errorf("the worker returned %v", err)
		}
	})
}

// add adds a job as the caller "all", and returns its ID.
func (b *bench) add(job *queuev1.NewJob) string {
	b.t.Helper()
	response, err := b.client.Enqueue(as(within(b.t), "all"), &queuev1.EnqueueRequest{Job: job})
	if err != nil {
		b.t.Fatal(err)
	}
	return response.GetJobId()
}

// stored returns a job as the store has it.
func (b *bench) stored(id string) *exyron.Job {
	b.t.Helper()
	job, err := b.store.Store.Job(within(b.t), id)
	if err != nil {
		b.t.Fatalf("the store has no job %q: %v", id, err)
	}
	return job
}

// waitFor waits until a condition holds, and fails the test if it does not within ten seconds.
func waitFor(t *testing.T, what string, holds func() bool) {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); !holds(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("it did not happen within ten seconds: %s", what)
		}
	}
}

// wantStatus checks that err is a status with this code whose one detail has this reason, and
// returns the detail.
func wantStatus(t *testing.T, err error, code codes.Code, reason queuev1.ErrorReason) *queuev1.ErrorDetail {
	t.Helper()
	if err == nil {
		t.Fatalf("the call worked, want %v with %v", code, reason)
	}
	made, ok := status.FromError(err)
	if !ok {
		t.Fatalf("the error is no status: %v", err)
	}
	details := made.Details()
	if len(details) != 1 {
		t.Fatalf("the status has %d details, want one: %v", len(details), err)
	}
	detail, ok := details[0].(*queuev1.ErrorDetail)
	if !ok {
		t.Fatalf("the detail of the status is a %T: %v", details[0], err)
	}
	if made.Code() != code || detail.GetReason() != reason {
		t.Fatalf("the status is %v with %v, want %v with %v: %v", made.Code(), detail.GetReason(), code, reason, err)
	}
	return detail
}

// wantCode checks that err is a status with this code that gRPC made itself, without a detail.
func wantCode(t *testing.T, err error, code codes.Code) {
	t.Helper()
	made, ok := status.FromError(err)
	if err == nil || !ok || made.Code() != code || len(made.Details()) != 0 {
		t.Fatalf("the call returned %v, want a plain %v", err, code)
	}
}

// leaks fails the test if goroutines of the server, of its clients, of a worker or of the store
// are left when the test ends: all that run code of gRPC or of this library. It gives them ten
// seconds, since a connection that was closed takes a moment to notice.
func leaks(t *testing.T) {
	t.Helper()
	t.Cleanup(func() {
		var left []string
		for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(20 * time.Millisecond) {
			if left = busy(); len(left) == 0 {
				return
			}
			if time.Now().After(deadline) {
				break
			}
		}
		t.Errorf("%d goroutines are left when the test ends:\n\n%s", len(left), strings.Join(left, "\n\n"))
	})
}

// busy returns the stacks of the goroutines that run code of gRPC or of this library, without
// the one that asks and without the tests that wait for the test that asks.
func busy() []string {
	stacks := make([]byte, 1<<20)
	for {
		n := runtime.Stack(stacks, true)
		if n < len(stacks) {
			stacks = stacks[:n]
			break
		}
		stacks = make([]byte, 2*len(stacks))
	}
	var left []string
	for i, stack := range strings.Split(string(stacks), "\n\n") {
		switch {
		case i == 0: // the goroutine that asks comes first
		case strings.Contains(stack, "testing.(*T).Run("): // a test that waits for a test in it
		case strings.Contains(stack, "testing.(*M).Run("): // the goroutine that started the tests
		case strings.Contains(stack, "google.golang.org/grpc"), strings.Contains(stack, "DragonUncaged/exyron-go"):
			left = append(left, stack)
		}
	}
	return left
}
