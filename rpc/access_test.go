package rpc

import (
	"context"
	"sync"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/DragonUncaged/exyron-go"
	"github.com/DragonUncaged/exyron-go/memstore"
	"github.com/DragonUncaged/exyron-go/rpc/queuev1"
)

// use says how the tests of access call one method of the service: for the queue "mail", and, if
// the method reads a job, for a job of that queue that has ended.
type use struct {
	adds bool // whether the method adds a job
	call func(ctx context.Context, client queuev1.ClientServiceClient, id string) error
}

// uses returns a use for each method of the service, by its name in the definition. The tests
// take the methods from the generated code and fail for one that is missing here, so a method
// cannot be added without the tests of access.
func uses() map[string]use {
	return map[string]use{
		"Enqueue": {adds: true, call: func(ctx context.Context, client queuev1.ClientServiceClient, _ string) error {
			_, err := client.Enqueue(ctx, &queuev1.EnqueueRequest{Job: mail()})
			return err
		}},
		"EnqueueBatch": {adds: true, call: func(ctx context.Context, client queuev1.ClientServiceClient, _ string) error {
			_, err := client.EnqueueBatch(ctx, &queuev1.EnqueueBatchRequest{Jobs: []*queuev1.NewJob{mail(), mail()}})
			return err
		}},
		"Call": {adds: true, call: func(ctx context.Context, client queuev1.ClientServiceClient, _ string) error {
			_, err := client.Call(ctx, &queuev1.CallRequest{Job: mail()})
			return err
		}},
		"AwaitJob": {call: func(ctx context.Context, client queuev1.ClientServiceClient, id string) error {
			_, err := client.AwaitJob(ctx, &queuev1.AwaitJobRequest{JobId: id})
			return err
		}},
		"GetJob": {call: func(ctx context.Context, client queuev1.ClientServiceClient, id string) error {
			_, err := client.GetJob(ctx, &queuev1.GetJobRequest{JobId: id})
			return err
		}},
	}
}

// TestAccessToEveryMethod checks the sign-in and the rule for queues for every method that the
// definition has. These are the lines "the caller is not signed in" and "the queue is not
// allowed" of the table of statuses.
func TestAccessToEveryMethod(t *testing.T) {
	b := start(t, nil)
	b.work("mail", map[string]exyron.Handler{"send": echo})
	id := b.add(mail())
	if _, err := b.client.AwaitJob(as(within(t), "all"), &queuev1.AwaitJobRequest{JobId: id}); err != nil {
		t.Fatal(err)
	}

	description := queuev1.ClientService_ServiceDesc
	if len(description.Streams) != 0 {
		t.Fatalf("the service has %d methods that are streams, which this test does not call", len(description.Streams))
	}
	table := uses()
	if len(table) != len(description.Methods) {
		t.Errorf("the tests of access know %d methods, and the definition has %d", len(table), len(description.Methods))
	}
	for _, method := range description.Methods {
		u, known := table[method.MethodName]
		if !known {
			t.Errorf("no test of access calls the method %s", method.MethodName)
			continue
		}
		t.Run(method.MethodName, func(t *testing.T) {
			added := b.store.added.Load()

			// Callers that the server does not know.
			for name, ctx := range map[string]context.Context{
				"no token":                within(t),
				"a token that is unknown": as(within(t), "stranger"),
				"an empty token":          as(within(t), ""),
			} {
				err := u.call(ctx, b.client, id)
				if got, _ := status.FromError(err); got.Code() != codes.Unauthenticated {
					t.Errorf("with %s the call returned %v, want UNAUTHENTICATED", name, err)
					continue
				}
				wantStatus(t, err, codes.Unauthenticated, queuev1.ErrorReason_ERROR_REASON_NOT_SIGNED_IN)
			}

			// Callers that the server knows, and that may not do this.
			denied := map[string]bool{"nobody": true, "other": true, "reader": u.adds}
			for token, deny := range denied {
				err := u.call(as(within(t), token), b.client, id)
				switch {
				case !deny:
					if err != nil {
						t.Errorf("the caller %q got %v, want no error", token, err)
					}
				case u.adds:
					wantStatus(t, err, codes.PermissionDenied, queuev1.ErrorReason_ERROR_REASON_NOT_ALLOWED)
				default:
					// A job in the queue of others looks exactly like one that is not there.
					wantStatus(t, err, codes.NotFound, queuev1.ErrorReason_ERROR_REASON_JOB_NOT_FOUND)
					if got, missing := status.Convert(err).Proto(), status.Convert(notFound(id)).Proto(); !proto.Equal(got, missing) {
						t.Errorf("the caller %q got the status %v for a job of others, and a job that is missing gives %v", token, got, missing)
					}
				}
			}
			if now := b.store.added.Load(); now != added {
				t.Errorf("callers that were not allowed made the server ask the store to add %d jobs", now-added)
			}

			// Callers that may.
			for _, token := range []string{"writer", "all"} {
				if err := u.call(as(within(t), token), b.client, id); err != nil {
					t.Errorf("the caller %q got %v, want no error", token, err)
				}
			}
			if now := b.store.added.Load(); u.adds && now == added {
				t.Error("callers that were allowed added no job")
			}
		})
	}
}

// TestNoMethodWithoutACaller calls every method of the service without the server, and so
// without a caller in the context. None may do anything then.
func TestNoMethodWithoutACaller(t *testing.T) {
	store := &faulty{Store: memstore.New()}
	defer func() { _ = store.Close() }()
	client, err := exyron.NewClient(store, exyron.ClientConfig{})
	if err != nil {
		t.Fatal(err)
	}
	s := &service{client: client, waiting: newCalls(0), maxBatch: 10}
	for _, method := range queuev1.ClientService_ServiceDesc.Methods {
		_, err := method.Handler(s, t.Context(), func(any) error { return nil }, nil)
		wantStatus(t, err, codes.Unauthenticated, queuev1.ErrorReason_ERROR_REASON_NOT_SIGNED_IN)
	}
	if store.added.Load() != 0 {
		t.Error("a method without a caller asked the store to add jobs")
	}
}

// TestQueueRule checks the rule for queues where a request names several queues, and where the
// queue is the name of the job.
func TestQueueRule(t *testing.T) {
	b := start(t, nil)
	ctx := as(within(t), "writer")

	// The queue of a job without one is its name.
	_, err := b.client.Enqueue(ctx, &queuev1.EnqueueRequest{Job: &queuev1.NewJob{Name: "send"}})
	wantStatus(t, err, codes.PermissionDenied, queuev1.ErrorReason_ERROR_REASON_NOT_ALLOWED)
	response, err := b.client.Enqueue(ctx, &queuev1.EnqueueRequest{Job: &queuev1.NewJob{Name: "mail"}})
	if err != nil || b.stored(response.GetJobId()).Queue != "mail" {
		t.Errorf("a job whose name is an allowed queue: %v, %v", response, err)
	}

	// One job of a batch in a queue of others: nothing is added.
	added := b.store.added.Load()
	_, err = b.client.EnqueueBatch(ctx, &queuev1.EnqueueBatchRequest{Jobs: []*queuev1.NewJob{
		mail(),
		{Name: "bill", Options: &queuev1.EnqueueOptions{Queue: "bills"}},
	}})
	wantStatus(t, err, codes.PermissionDenied, queuev1.ErrorReason_ERROR_REASON_NOT_ALLOWED)
	if now := b.store.added.Load(); now != added {
		t.Errorf("the server asked the store to add %d jobs of a batch that was not allowed", now-added)
	}

	// The names of queues are compared as they are.
	_, err = b.client.Enqueue(ctx, &queuev1.EnqueueRequest{Job: mail(func(job *queuev1.NewJob) { job.Options.Queue = "Mail" })})
	wantStatus(t, err, codes.PermissionDenied, queuev1.ErrorReason_ERROR_REASON_NOT_ALLOWED)
}

// TestAuthenticator checks what the server makes of the answers of an Authenticator.
func TestAuthenticator(t *testing.T) {
	var (
		mu      sync.Mutex
		methods []string
	)
	b := start(t, func(config *Config) {
		tokens := config.Authenticate
		config.Authenticate = func(ctx context.Context, method string) (Identity, error) {
			mu.Lock()
			methods = append(methods, method)
			mu.Unlock()
			if token, _ := BearerToken(ctx); token == "banned" {
				return Identity{}, status.Error(codes.PermissionDenied, "this caller is banned")
			}
			return tokens(ctx, method)
		}
		config.Options = []grpc.ServerOption{grpc.ChainUnaryInterceptor(
			func(ctx context.Context, request any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
				// An interceptor of the program runs after the sign-in, and sees who calls.
				who, ok := IdentityFromContext(ctx)
				mu.Lock()
				methods = append(methods, "interceptor for "+who.Name)
				mu.Unlock()
				if !ok {
					return nil, status.Error(codes.Internal, "an interceptor ran before the sign-in")
				}
				return handler(ctx, request)
			})}
	})
	seen := func() []string {
		mu.Lock()
		defer mu.Unlock()
		all := methods
		methods = nil
		return all
	}

	// The Authenticator is asked with the full name of the method, and the interceptor is not
	// reached by a caller that is not let in.
	_, err := b.client.GetJob(within(t), &queuev1.GetJobRequest{JobId: "none"})
	wantStatus(t, err, codes.Unauthenticated, queuev1.ErrorReason_ERROR_REASON_NOT_SIGNED_IN)
	if got := seen(); len(got) != 1 || got[0] != queuev1.ClientService_GetJob_FullMethodName {
		t.Errorf("for a caller without a token the server asked %q", got)
	}
	_, err = b.client.GetJob(as(within(t), "reader"), &queuev1.GetJobRequest{JobId: "none"})
	wantStatus(t, err, codes.NotFound, queuev1.ErrorReason_ERROR_REASON_JOB_NOT_FOUND)
	if got := seen(); len(got) != 2 || got[0] != queuev1.ClientService_GetJob_FullMethodName || got[1] != "interceptor for reader" {
		t.Errorf("for a caller with a token the server asked %q", got)
	}

	// A status of its own is passed on as it is. Any other error is not shown to the caller.
	_, err = b.client.GetJob(as(within(t), "banned"), &queuev1.GetJobRequest{JobId: "none"})
	if got := status.Convert(err); got.Code() != codes.PermissionDenied || got.Message() != "this caller is banned" {
		t.Errorf("the status of the Authenticator arrived as %v", err)
	}
	_, err = b.client.GetJob(as(within(t), "stranger"), &queuev1.GetJobRequest{JobId: "none"})
	wantStatus(t, err, codes.Unauthenticated, queuev1.ErrorReason_ERROR_REASON_NOT_SIGNED_IN)
	if text := status.Convert(err).Message(); text != "the server does not know the caller" {
		t.Errorf("a caller that is not let in is told %q", text)
	}
	seen()

	// Methods that the server does not have need the sign-in too, so that a caller that it does
	// not know cannot find out what it has.
	for _, method := range []string{"/exyron.queue.v1.ClientService/Nothing", "/exyron.queue.v1.WorkerService/Claim", "/grpc.reflection.v1.ServerReflection/ServerReflectionInfo"} {
		err := b.conn.Invoke(within(t), method, &queuev1.GetJobRequest{}, &queuev1.GetJobResponse{})
		wantStatus(t, err, codes.Unauthenticated, queuev1.ErrorReason_ERROR_REASON_NOT_SIGNED_IN)
		err = b.conn.Invoke(as(within(t), "reader"), method, &queuev1.GetJobRequest{}, &queuev1.GetJobResponse{})
		wantCode(t, err, codes.Unimplemented)
		if got := seen(); len(got) != 2 || got[0] != method || got[1] != method {
			t.Errorf("for the method %s the server asked %q", method, got)
		}
	}
}
