package rpcredis

import (
	"context"
	"net"
	"net/url"
	"os"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/redis/rueidis"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/types/known/durationpb"

	exyron "github.com/DragonUncaged/exyron-go"
	"github.com/DragonUncaged/exyron-go/internal/ulid"
	"github.com/DragonUncaged/exyron-go/redisstore"
	"github.com/DragonUncaged/exyron-go/rpc"
	"github.com/DragonUncaged/exyron-go/rpc/queuev1"
)

// addressVariable names the environment variable with the URL of the Redis to test with.
const addressVariable = "EXYRON_REDIS_URL"

// address returns the URL of the Redis to test with, and skips the test if there is none. On
// GitHub a test without one fails, so that it cannot be left out there without anybody noticing.
func address(t *testing.T) string {
	t.Helper()
	target := os.Getenv(addressVariable)
	if target == "" {
		if os.Getenv("GITHUB_ACTIONS") != "" {
			t.Fatalf("%s is not set", addressVariable)
		}
		t.Skipf("skipped: %s is not set, for example to redis://localhost:6390", addressVariable)
	}
	u, err := url.Parse(target)
	if err != nil {
		t.Fatalf("%s is not a URL", addressVariable)
	}
	// A Redis on the usual port is likely to hold data that somebody needs.
	if port := u.Port(); port == "" || port == "6379" {
		t.Fatalf("%s names port 6379, where the tests do not run", addressVariable)
	}
	return target
}

// scene is a server on a store in Redis, with a client that is connected to it. Each scene has a
// key prefix of its own and queues of its own, and removes what it wrote when its test ends.
type scene struct {
	t      *testing.T
	prefix string
	mail   string         // the queue that the callers "caller" and "worker" may use
	bills  string         // another queue, which only the caller "all" may use
	redis  rueidis.Client // looks into Redis, and removes the keys at the end
	store  *redisstore.Store
	client queuev1.ClientServiceClient
	worker queuev1.WorkerServiceClient
	seen   *reported
}

func newScene(t *testing.T) *scene {
	t.Helper()
	target := address(t)
	leaks(t) // It looks last, when all that follows here is closed.
	option, err := rueidis.ParseURL(target)
	if err != nil {
		t.Fatal(err)
	}
	option.DisableCache = true
	direct, err := rueidis.NewClient(option)
	if err != nil {
		t.Fatal(err)
	}
	id := ulid.New()
	s := &scene{t: t, prefix: "test-" + id, mail: "mail-" + id, bills: "bills-" + id, redis: direct, seen: &reported{}}
	t.Cleanup(func() {
		s.clean()
		direct.Close()
	})
	store, err := redisstore.Open(t.Context(), target, redisstore.KeyPrefix(s.prefix))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	s.store = store
	t.Cleanup(func() {
		if err := store.Close(); err != nil {
			t.Errorf("Close returned %v", err)
		}
	})
	conn := s.serve(store)
	s.client, s.worker = queuev1.NewClientServiceClient(conn), queuev1.NewWorkerServiceClient(conn)
	return s
}

// serve runs a server for the store of the scene until the test ends, and returns a connection to
// it. workers is what the server gets as its WorkerStore.
func (s *scene) serve(workers exyron.Storage) *grpc.ClientConn {
	s.t.Helper()
	client, err := exyron.NewClient(s.store, exyron.ClientConfig{})
	if err != nil {
		s.t.Fatal(err)
	}
	server, err := rpc.NewServer(client, rpc.Config{
		Authenticate: rpc.Tokens(map[string]rpc.Identity{
			"caller": {Name: "caller", Queues: []string{s.mail}, CanEnqueue: true},
			"worker": {Name: "worker", Queues: []string{s.mail}, CanWork: true},
			"all":    {Name: "all", AllQueues: true, CanEnqueue: true, CanWork: true},
		}),
		WorkerStore: workers,
		OnError:     s.seen.add,
	})
	if err != nil {
		s.t.Fatal(err)
	}
	var listen net.ListenConfig
	listener, err := listen.Listen(s.t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		s.t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	returned := make(chan error, 1)
	go func() { returned <- server.Run(ctx, listener) }()
	s.t.Cleanup(func() {
		cancel()
		if err := <-returned; err != nil {
			s.t.Errorf("Run returned %v", err)
		}
	})
	conn, err := grpc.NewClient("passthrough:///"+listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		s.t.Fatal(err)
	}
	s.t.Cleanup(func() { _ = conn.Close() })
	return conn
}

// as returns the context of a caller that sends a token. It ends with the test, and after half a
// minute at the latest, so that a call that hangs fails the test.
func (s *scene) as(token string) context.Context {
	s.t.Helper()
	ctx, cancel := context.WithTimeout(s.t.Context(), 30*time.Second)
	s.t.Cleanup(cancel)
	return metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+token)
}

// clean removes the keys of the scene.
func (s *scene) clean() {
	ctx := context.WithoutCancel(s.t.Context())
	for cursor := uint64(0); ; {
		entry, err := s.redis.Do(ctx, s.redis.B().Scan().Cursor(cursor).Match(s.prefix+":*").Count(1000).Build()).AsScanEntry()
		if err != nil {
			s.t.Errorf("SCAN: %v", err)
			return
		}
		for _, name := range entry.Elements {
			if err := s.redis.Do(ctx, s.redis.B().Del().Key(name).Build()).Error(); err != nil {
				s.t.Errorf("DEL: %v", err)
			}
		}
		if cursor = entry.Cursor; cursor == 0 {
			return
		}
	}
}

// inSet reports whether a sorted set of the scene has a member. name is the name of the key
// without the prefix.
func (s *scene) inSet(name, member string) bool {
	s.t.Helper()
	reply := s.redis.Do(s.t.Context(), s.redis.B().Zscore().Key(s.prefix+":"+name).Member(member).Build())
	switch err := reply.Error(); {
	case err == nil:
		return true
	case rueidis.IsRedisNil(err):
		return false
	default:
		s.t.Fatalf("ZSCORE: %v", err)
		return false
	}
}

// add adds a job to a queue through the server, and returns its ID.
func (s *scene) add(queue string) string {
	s.t.Helper()
	response, err := s.client.Enqueue(s.as("all"), &queuev1.EnqueueRequest{Job: &queuev1.NewJob{
		Name:        "send",
		PayloadJson: []byte(`{"to":"Ada"}`),
		Options:     &queuev1.EnqueueOptions{Queue: queue},
	}})
	if err != nil {
		s.t.Fatal(err)
	}
	return response.GetJobId()
}

// read returns a job as the server returns it.
func (s *scene) read(id string) *queuev1.Job {
	s.t.Helper()
	response, err := s.client.GetJob(s.as("all"), &queuev1.GetJobRequest{JobId: id})
	if err != nil {
		s.t.Fatalf("GetJob for the job %q: %v", id, err)
	}
	return response.GetJob()
}

// fetch asks a server for up to limit jobs of a queue, and waits for up to wait for one.
func (s *scene) fetch(worker queuev1.WorkerServiceClient, queue string, limit int32, wait time.Duration) []*queuev1.Assignment {
	s.t.Helper()
	request := &queuev1.FetchJobsRequest{Queue: queue, MaxJobs: limit}
	if wait > 0 {
		request.Wait = durationpb.New(wait)
	}
	response, err := worker.FetchJobs(s.as("all"), request)
	if err != nil {
		s.t.Fatal(err)
	}
	return response.GetAssignments()
}

// one fetches one job of a queue, which has to come within ten seconds.
func (s *scene) one(queue string) *queuev1.Assignment {
	s.t.Helper()
	fetched := s.fetch(s.worker, queue, 1, 10*time.Second)
	if len(fetched) != 1 {
		s.t.Fatalf("FetchJobs returned %d jobs, want one", len(fetched))
	}
	return fetched[0]
}

// ready asks for one job of a queue without waiting.
func (s *scene) ready(queue string) []*queuev1.Assignment {
	s.t.Helper()
	return s.fetch(s.worker, queue, 1, 0)
}

// finish says what happened in a run, and returns the answer.
func (s *scene) finish(outcome *queuev1.Outcome) *queuev1.FinishJobResponse {
	s.t.Helper()
	response, err := s.worker.FinishJob(s.as("all"), &queuev1.FinishJobRequest{Outcome: outcome})
	if err != nil {
		s.t.Fatal(err)
	}
	return response
}

// renew renews claims, and returns the IDs of the jobs that are lost.
func (s *scene) renew(claims ...*queuev1.Claim) []string {
	s.t.Helper()
	response, err := s.worker.RenewJobs(s.as("all"), &queuev1.RenewJobsRequest{Claims: claims})
	if err != nil {
		s.t.Fatal(err)
	}
	return response.GetLostJobIds()
}

// quiet fails the test if a server of the scene reported an error of the store.
func (s *scene) quiet() {
	s.t.Helper()
	if errs := s.seen.all(); len(errs) != 0 {
		s.t.Errorf("the servers reported %d errors: %v", len(errs), errs)
	}
}

// succeeded is the outcome of a run that returned a result.
func succeeded(claim *queuev1.Claim, result string) *queuev1.Outcome {
	return &queuev1.Outcome{Claim: claim, Result: &queuev1.Outcome_Success{Success: &queuev1.Success{ResultJson: []byte(result)}}}
}

// failed is the outcome of a run that failed.
func failed(claim *queuev1.Claim, failure *queuev1.Failure) *queuev1.Outcome {
	return &queuev1.Outcome{Claim: claim, Result: &queuev1.Outcome_Failure{Failure: failure}}
}

// released is the outcome of a job that is given back.
func released(claim *queuev1.Claim, started bool) *queuev1.Outcome {
	return &queuev1.Outcome{Claim: claim, Result: &queuev1.Outcome_Release{Release: &queuev1.Release{Started: started}}}
}

// reported collects what the servers of a scene tell their OnError.
type reported struct {
	mu   sync.Mutex
	errs []error
}

func (r *reported) add(_ context.Context, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.errs = append(r.errs, err)
}

func (r *reported) all() []error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.errs)
}

// waitFor waits until a condition holds, and fails the test if it does not within ten seconds.
func waitFor(t *testing.T, what string, holds func() bool) {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); !holds(); time.Sleep(20 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("it did not happen within ten seconds: %s", what)
		}
	}
}

// leaks fails the test if goroutines of a server, of its clients or of the store are left when
// the test ends: all that run code of gRPC or of this library. It gives them ten seconds, since
// a connection that was closed takes a moment to notice.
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
