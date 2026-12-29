package rpc

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"io"
	"math/big"
	"net"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/reflection/grpc_reflection_v1"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	"github.com/DragonUncaged/exyron-go"
	"github.com/DragonUncaged/exyron-go/memstore"
	"github.com/DragonUncaged/exyron-go/rpc/queuev1"
)

// newClient returns a client of the library on a store in memory that the test closes.
func newClient(t *testing.T) *exyron.Client {
	t.Helper()
	store := memstore.New()
	t.Cleanup(func() { _ = store.Close() })
	client, err := exyron.NewClient(store, exyron.ClientConfig{})
	if err != nil {
		t.Fatal(err)
	}
	return client
}

func TestNewServerRefuses(t *testing.T) {
	client := newClient(t)
	authenticate := Tokens(callers())
	pass := func(ctx context.Context, request any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		return handler(ctx, request)
	}
	passStream := func(srv any, stream grpc.ServerStream, _ *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		return handler(srv, stream)
	}
	for name, c := range map[string]struct {
		client *exyron.Client
		config Config
	}{
		"no client":                    {nil, Config{Authenticate: authenticate}},
		"no sign-in":                   {client, Config{}},
		"a negative size":              {client, Config{Authenticate: authenticate, MaxMessageBytes: -1}},
		"a negative batch":             {client, Config{Authenticate: authenticate, MaxBatchJobs: -1}},
		"a negative number of waiters": {client, Config{Authenticate: authenticate, MaxWaitingCalls: -1}},
		"a negative time to stop":      {client, Config{Authenticate: authenticate, StopTimeout: -time.Second}},
		"a negative number of jobs":    {client, Config{Authenticate: authenticate, MaxFetchJobs: -1}},
		"a negative time to wait":      {client, Config{Authenticate: authenticate, MaxFetchWait: -time.Second}},
		"a negative number of workers": {client, Config{Authenticate: authenticate, MaxWaitingFetches: -1}},
		"a negative number of claims":  {client, Config{Authenticate: authenticate, MaxRenewClaims: -1}},
		"a negative number of queues":  {client, Config{Authenticate: authenticate, MaxWorkerQueues: -1}},
		"TLS without a certificate":    {client, Config{Authenticate: authenticate, TLS: &tls.Config{MinVersion: tls.VersionTLS13}}},
		"an option that takes the place of the sign-in": {client, Config{
			Authenticate: authenticate,
			Options:      []grpc.ServerOption{grpc.UnaryInterceptor(pass)},
		}},
		"an option that takes the place of the sign-in of streams": {client, Config{
			Authenticate: authenticate,
			Options:      []grpc.ServerOption{grpc.StreamInterceptor(passStream)},
		}},
	} {
		if server, err := NewServer(c.client, c.config); err == nil || server != nil {
			t.Errorf("with %s, NewServer returned %v, %v", name, server, err)
		}
	}

	server, err := NewServer(client, Config{Authenticate: authenticate})
	if err != nil {
		t.Fatal(err)
	}
	if c := server.config; c.MaxMessageBytes != DefaultMaxMessageBytes || c.MaxBatchJobs != DefaultMaxBatchJobs ||
		c.MaxWaitingCalls != DefaultMaxWaitingCalls || c.StopTimeout != DefaultStopTimeout || c.Reflection || c.InsecureAllowRemote ||
		c.MaxFetchJobs != DefaultMaxFetchJobs || c.MaxFetchWait != DefaultMaxFetchWait ||
		c.MaxWaitingFetches != DefaultMaxWaitingFetches || c.MaxRenewClaims != DefaultMaxRenewClaims ||
		c.MaxWorkerQueues != DefaultMaxWorkerQueues || c.WorkerStore != nil {
		t.Errorf("a server without settings has %+v", c)
	}
	if server.keeper != nil || server.fetching.limit != DefaultMaxWaitingFetches || server.waiting.limit != DefaultMaxWaitingCalls {
		t.Errorf("a server without settings does regular work for workers, or lets %d calls wait for jobs to run and %d for jobs to end",
			server.fetching.limit, server.waiting.limit)
	}
}

func TestCheckLocal(t *testing.T) {
	for name, c := range map[string]struct {
		address net.Addr
		local   bool
	}{
		"127.0.0.1":            {&net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 50051}, true},
		"another of 127":       {&net.TCPAddr{IP: net.IPv4(127, 8, 9, 1)}, true},
		"::1":                  {&net.TCPAddr{IP: net.IPv6loopback}, true},
		"127.0.0.1 in IPv6":    {&net.TCPAddr{IP: net.ParseIP("::ffff:127.0.0.1")}, true},
		"a Unix socket":        {&net.UnixAddr{Name: "/run/exyron.sock", Net: "unix"}, true},
		"every address":        {&net.TCPAddr{IP: net.IPv4zero}, false},
		"every address, IPv6":  {&net.TCPAddr{IP: net.IPv6unspecified}, false},
		"no address":           {&net.TCPAddr{}, false},
		"a private network":    {&net.TCPAddr{IP: net.IPv4(192, 168, 1, 5)}, false},
		"a public address":     {&net.TCPAddr{IP: net.ParseIP("2001:db8::1")}, false},
		"UDP":                  {&net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)}, false},
		"a listener in memory": {bufconn.Listen(1).Addr(), false},
		"nothing":              {nil, false},
	} {
		if err := checkLocal(c.address); (err == nil) != c.local {
			t.Errorf("%s: checkLocal returned %v", name, err)
		}
	}
}

// listen returns a listener on a real address.
func listen(t *testing.T, network, address string) net.Listener {
	t.Helper()
	var config net.ListenConfig
	listener, err := config.Listen(t.Context(), network, address)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	return listener
}

// TestPlaintextOnlyLocal checks that a server without TLS serves only where no other machine
// reaches it, unless it is told otherwise.
func TestPlaintextOnlyLocal(t *testing.T) {
	leaks(t)
	everywhere := net.JoinHostPort(net.IPv4zero.String(), "0")
	socket := filepath.Join(t.TempDir(), "s")
	for name, c := range map[string]struct {
		network, address string
		allowRemote      bool
		serves           bool
	}{
		"the loopback address":            {"tcp", "127.0.0.1:0", false, true},
		"a Unix socket":                   {"unix", socket, false, true},
		"every address":                   {"tcp", everywhere, false, false},
		"every address, which is allowed": {"tcp", everywhere, true, true},
	} {
		t.Run(name, func(t *testing.T) {
			listener := listen(t, c.network, c.address)
			server, err := NewServer(newClient(t), Config{Authenticate: Tokens(callers()), InsecureAllowRemote: c.allowRemote})
			if err != nil {
				t.Fatal(err)
			}
			if !c.serves {
				if err := server.Run(t.Context(), listener); err == nil || !strings.Contains(err.Error(), "TLS") {
					t.Errorf("Run returned %v, want an error about TLS", err)
				}
				if conn, err := listener.Accept(); err == nil {
					_ = conn.Close()
					t.Error("the listener is still open after Run refused it")
				}
				return
			}
			stop := run(t, server, listener)
			target := "unix://" + c.address
			if tcp, ok := listener.Addr().(*net.TCPAddr); ok {
				target = "passthrough:///" + net.JoinHostPort("127.0.0.1", strconv.Itoa(tcp.Port))
			}
			conn, err := grpc.NewClient(target, grpc.WithTransportCredentials(insecure.NewCredentials()))
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = conn.Close() }()
			_, err = queuev1.NewClientServiceClient(conn).GetJob(as(within(t), "reader"), &queuev1.GetJobRequest{JobId: "none"})
			wantStatus(t, err, codes.NotFound, queuev1.ErrorReason_ERROR_REASON_JOB_NOT_FOUND)
			if err := stop(); err != nil {
				t.Errorf("Run returned %v", err)
			}
			if conn, err := listener.Accept(); err == nil {
				_ = conn.Close()
				t.Error("the listener is still open after Run returned")
			}
		})
	}

	// A listener in memory has no address that says where it is, so it counts as one that
	// others reach.
	server, err := NewServer(newClient(t), Config{Authenticate: Tokens(callers())})
	if err != nil {
		t.Fatal(err)
	}
	memory := bufconn.Listen(1024)
	if err := server.Run(t.Context(), memory); err == nil {
		t.Error("a server without TLS ran on a listener in memory")
	}
	if conn, err := memory.Dial(); err == nil {
		_ = conn.Close()
		t.Error("the listener in memory is still open after Run refused it")
	}
}

func TestRunOnce(t *testing.T) {
	leaks(t)
	server, err := NewServer(newClient(t), Config{Authenticate: Tokens(callers()), InsecureAllowRemote: true})
	if err != nil {
		t.Fatal(err)
	}
	if err := server.Run(t.Context(), nil); err == nil {
		t.Error("Run without a listener returned no error")
	}
	stop := run(t, server, bufconn.Listen(1024))
	waitFor(t, "the server runs", server.started.Load)
	second := bufconn.Listen(1024)
	if err := server.Run(t.Context(), second); err == nil {
		t.Error("the second Run returned no error")
	}
	if conn, err := second.Dial(); err == nil {
		_ = conn.Close()
		t.Error("the listener of the second Run is still open")
	}
	if err := stop(); err != nil {
		t.Errorf("the first Run returned %v", err)
	}
}

// broken is a listener that takes no connection.
type broken struct{ net.Listener }

func (broken) Accept() (net.Conn, error) { return nil, errors.New("the network is gone") }

func TestRunWithAListenerThatFails(t *testing.T) {
	leaks(t)
	server, err := NewServer(newClient(t), Config{Authenticate: Tokens(callers()), InsecureAllowRemote: true})
	if err != nil {
		t.Fatal(err)
	}
	memory := bufconn.Listen(1024)
	if err := server.Run(t.Context(), broken{memory}); err == nil || !strings.Contains(err.Error(), "the network is gone") {
		t.Errorf("Run returned %v, want the error of the listener", err)
	}
	if conn, err := memory.Dial(); err == nil {
		_ = conn.Close()
		t.Error("the listener is still open after Run returned")
	}
}

func TestListenAndRun(t *testing.T) {
	leaks(t)
	config := Config{Authenticate: Tokens(callers())}
	server, err := NewServer(newClient(t), config)
	if err != nil {
		t.Fatal(err)
	}
	if err := server.ListenAndRun(t.Context(), "no address at all"); err == nil {
		t.Error("ListenAndRun on an address that is none returned no error")
	}
	if err := server.ListenAndRun(t.Context(), net.JoinHostPort(net.IPv4zero.String(), "0")); err == nil || !strings.Contains(err.Error(), "TLS") {
		t.Errorf("ListenAndRun on every address, without TLS, returned %v", err)
	}

	// A port that is free: one that a listener just had.
	probe := listen(t, "tcp", "127.0.0.1:0")
	address := probe.Addr().String()
	if err := probe.Close(); err != nil {
		t.Fatal(err)
	}
	if server, err = NewServer(newClient(t), config); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	returned := make(chan error, 1)
	go func() { returned <- server.ListenAndRun(ctx, address) }()
	conn, err := grpc.NewClient("passthrough:///"+address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	_, err = queuev1.NewClientServiceClient(conn).GetJob(as(within(t), "reader"), &queuev1.GetJobRequest{JobId: "none"}, grpc.WaitForReady(true))
	wantStatus(t, err, codes.NotFound, queuev1.ErrorReason_ERROR_REASON_JOB_NOT_FOUND)
	cancel()
	if err := <-returned; err != nil {
		t.Errorf("ListenAndRun returned %v", err)
	}
}

// TestStopWhileCallsWait checks the stop: calls that wait are told to ask elsewhere, no job is
// lost or changed, and nothing is left running.
func TestStopWhileCallsWait(t *testing.T) {
	b := start(t, nil)
	ctx := as(within(t), "writer")
	id := b.add(mail())
	before := b.stored(id)

	awaited := make(chan error, 3)
	for range cap(awaited) {
		go func() {
			_, err := b.client.AwaitJob(ctx, &queuev1.AwaitJobRequest{JobId: id})
			awaited <- err
		}()
	}
	var header metadata.MD
	called := make(chan error, 1)
	go func() {
		_, err := b.client.Call(ctx, &queuev1.CallRequest{Job: mail()}, grpc.Header(&header))
		called <- err
	}()
	watch, err := grpc_health_v1.NewHealthClient(b.conn).Watch(ctx, &grpc_health_v1.HealthCheckRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if first, err := watch.Recv(); err != nil || first.GetStatus() != grpc_health_v1.HealthCheckResponse_SERVING {
		t.Fatalf("the health of a server that runs is %v, %v", first, err)
	}
	waitFor(t, "four calls wait", func() bool { return b.server.waiting.count() == 4 })

	if err := b.stop(); err != nil {
		t.Errorf("Run returned %v after a stop in which no call had to be cut off", err)
	}

	for range cap(awaited) {
		detail := wantStatus(t, <-awaited, codes.Unavailable, queuev1.ErrorReason_ERROR_REASON_SERVER_STOPPING)
		if !slices.Equal(detail.GetJobIds(), []string{id}) {
			t.Errorf("the status of AwaitJob has the ids %q, want that of its job", detail.GetJobIds())
		}
	}
	detail := wantStatus(t, <-called, codes.Unavailable, queuev1.ErrorReason_ERROR_REASON_SERVER_STOPPING)
	ids := header.Get(JobIDHeader)
	if len(ids) != 1 || !slices.Equal(detail.GetJobIds(), ids) {
		t.Fatalf("the call has the header %q and the status has the ids %q, want the id of its job in both", ids, detail.GetJobIds())
	}

	// The health service says that the server stops, or the watch ends as the calls did.
	for {
		update, err := watch.Recv()
		if err != nil {
			wantStatus(t, err, codes.Unavailable, queuev1.ErrorReason_ERROR_REASON_SERVER_STOPPING)
			break
		}
		if update.GetStatus() != grpc_health_v1.HealthCheckResponse_NOT_SERVING {
			t.Errorf("the health of a server that stops is %v", update.GetStatus())
		}
	}

	// No job is lost or changed: the one that was waited for, and the one that the call added.
	if after := b.stored(id); !reflect.DeepEqual(before, after) {
		t.Errorf("the job that calls waited for was %+v and is %+v after the stop", before, after)
	}
	if job := b.stored(ids[0]); job.Status != exyron.StatusPending || job.Attempt != 1 || job.Queue != "mail" {
		t.Errorf("the job of the call that was told to ask elsewhere is stored as %+v", job)
	}

	// Nothing is served any more.
	if b.server.waiting.count() != 0 || b.server.streams.count() != 0 {
		t.Errorf("%d calls and %d streams still count as running", b.server.waiting.count(), b.server.streams.count())
	}
	if conn, err := b.listener.Dial(); err == nil {
		_ = conn.Close()
		t.Error("the listener is still open after the stop")
	}
	_, err = b.client.GetJob(ctx, &queuev1.GetJobRequest{JobId: id})
	wantCode(t, err, codes.Unavailable)
}

// TestStopCutsOff checks that a stop does not wait forever for a call that does not end.
func TestStopCutsOff(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	b := setup{cut: true, change: func(config *Config) {
		config.StopTimeout = 100 * time.Millisecond
		config.Options = []grpc.ServerOption{grpc.ChainUnaryInterceptor(
			func(ctx context.Context, request any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
				close(entered)
				<-release // a call that does not look at its context
				return handler(ctx, request)
			})}
	}}.start(t)
	result := make(chan error, 1)
	ctx := as(within(t), "reader")
	go func() {
		_, err := b.client.GetJob(ctx, &queuev1.GetJobRequest{JobId: "none"})
		result <- err
	}()
	<-entered
	began := time.Now()
	err := b.stop()
	if err == nil || !strings.Contains(err.Error(), "cut off") {
		t.Errorf("Run returned %v, want an error that says that calls were cut off", err)
	}
	if took := time.Since(began); took < 100*time.Millisecond || took > 5*time.Second {
		t.Errorf("the stop took %v, want a little more than the StopTimeout of 100ms", took)
	}
	wantCode(t, <-result, codes.Unavailable)
	close(release)
}

func TestLimits(t *testing.T) {
	t.Run("the size of a request", func(t *testing.T) {
		b := start(t, func(config *Config) { config.MaxMessageBytes = 1024 })
		ctx := as(within(t), "writer")
		large := mail(func(job *queuev1.NewJob) { job.PayloadJson = []byte(`"` + strings.Repeat("a", 2000) + `"`) })
		_, err := b.client.Enqueue(ctx, &queuev1.EnqueueRequest{Job: large})
		wantCode(t, err, codes.ResourceExhausted)
		small := mail(func(job *queuev1.NewJob) { job.PayloadJson = []byte(`"` + strings.Repeat("a", 500) + `"`) })
		if _, err := b.client.Enqueue(ctx, &queuev1.EnqueueRequest{Job: small}); err != nil {
			t.Errorf("a request below the limit returned %v", err)
		}
		if added := b.store.added.Load(); added != 1 {
			t.Errorf("the store was asked to add %d jobs, want only the small one", added)
		}
	})

	t.Run("the jobs of a batch", func(t *testing.T) {
		b := start(t, func(config *Config) { config.MaxBatchJobs = 2 })
		ctx := as(within(t), "writer")
		_, err := b.client.EnqueueBatch(ctx, &queuev1.EnqueueBatchRequest{Jobs: []*queuev1.NewJob{mail(), mail(), mail()}})
		wantStatus(t, err, codes.ResourceExhausted, queuev1.ErrorReason_ERROR_REASON_BATCH_TOO_LARGE)
		if added := b.store.added.Load(); added != 0 {
			t.Errorf("the store was asked to add %d jobs of a batch that was too large", added)
		}
		if _, err := b.client.EnqueueBatch(ctx, &queuev1.EnqueueBatchRequest{Jobs: []*queuev1.NewJob{mail(), mail()}}); err != nil {
			t.Errorf("a batch at the limit returned %v", err)
		}
	})

	t.Run("the calls that wait", func(t *testing.T) {
		b := start(t, func(config *Config) { config.MaxWaitingCalls = 2 })
		id := b.add(mail())
		ctx, leave := context.WithCancel(as(within(t), "writer"))
		defer leave()
		results := make(chan error, 3)
		await := func(ctx context.Context) {
			_, err := b.client.AwaitJob(ctx, &queuev1.AwaitJobRequest{JobId: id})
			results <- err
		}
		first, leaveFirst := context.WithCancel(ctx)
		defer leaveFirst()
		go await(first)
		go await(ctx)
		waitFor(t, "two calls wait", func() bool { return b.server.waiting.count() == 2 })

		// No third call may wait, and a Call that may not wait adds no job.
		added := b.store.added.Load()
		_, err := b.client.AwaitJob(ctx, &queuev1.AwaitJobRequest{JobId: id})
		wantStatus(t, err, codes.ResourceExhausted, queuev1.ErrorReason_ERROR_REASON_TOO_MANY_WAITING)
		_, err = b.client.Call(ctx, &queuev1.CallRequest{Job: mail()})
		wantStatus(t, err, codes.ResourceExhausted, queuev1.ErrorReason_ERROR_REASON_TOO_MANY_WAITING)
		if now := b.store.added.Load(); now != added {
			t.Errorf("a call that could not wait made the server ask the store to add %d jobs", now-added)
		}
		// Calls that do not wait are not held up.
		if _, err := b.client.GetJob(ctx, &queuev1.GetJobRequest{JobId: id}); err != nil {
			t.Errorf("GetJob returned %v while no more calls could wait", err)
		}

		// A caller that leaves makes room for another one.
		leaveFirst()
		if code := status.Code(<-results); code != codes.Canceled {
			t.Errorf("the call of the caller that left ended with %v", code)
		}
		waitFor(t, "the caller that left counts no more", func() bool { return b.server.waiting.count() == 1 })
		go await(ctx)
		waitFor(t, "two calls wait again", func() bool { return b.server.waiting.count() == 2 })

		leave()
		for range 2 {
			if code := status.Code(<-results); code != codes.Canceled {
				t.Errorf("a call of a caller that left ended with %v", code)
			}
		}
		waitFor(t, "no call waits", func() bool { return b.server.waiting.count() == 0 })
	})
}

// TestCostOfWaiting measures what a call that waits costs, with a store that tells when a job
// ends and with one that has to be asked, and checks that the cost goes away with the caller.
func TestCostOfWaiting(t *testing.T) {
	for name, wrap := range map[string]func(*faulty) exyron.Storage{
		"a store that tells when a job ends": nil,
		"a store that has to be asked":       func(store *faulty) exyron.Storage { return polled{store} },
	} {
		t.Run(name, func(t *testing.T) {
			const waiters = 500
			b := setup{wrap: wrap, change: func(config *Config) { config.MaxWaitingCalls = waiters }}.start(t)
			id := b.add(mail())
			ctx, leave := context.WithCancel(as(within(t), "reader"))
			defer leave()

			var before, during runtime.MemStats
			runtime.GC()
			runtime.ReadMemStats(&before)
			goroutines := runtime.NumGoroutine()
			results := make(chan error, waiters)
			for range waiters {
				go func() {
					_, err := b.client.AwaitJob(ctx, &queuev1.AwaitJobRequest{JobId: id})
					results <- err
				}()
			}
			waitFor(t, "all calls wait", func() bool { return b.server.waiting.count() == waiters })
			runtime.GC()
			runtime.ReadMemStats(&during)
			each := float64(runtime.NumGoroutine()-goroutines) / waiters
			heap := (float64(during.HeapAlloc) - float64(before.HeapAlloc)) / waiters
			t.Logf("%d calls wait for one job: %.2f goroutines and %.0f bytes of heap for each, with the side of the caller, which is in this process too",
				waiters, each, heap)
			// One goroutine of the test makes each call, and one of gRPC serves it. The server
			// adds none of its own.
			if each > 2.2 {
				t.Errorf("a call that waits takes %.2f goroutines, want two: that of the caller and that of gRPC", each)
			}

			leave()
			for range waiters {
				if code := status.Code(<-results); code != codes.Canceled {
					t.Errorf("a call of a caller that left ended with %v", code)
				}
			}
			waitFor(t, "no call waits", func() bool { return b.server.waiting.count() == 0 })
			waitFor(t, "the goroutines of the calls are gone", func() bool { return runtime.NumGoroutine() <= goroutines+5 })
		})
	}
}

func TestHealth(t *testing.T) {
	b := start(t, nil)
	health := grpc_health_v1.NewHealthClient(b.conn)
	for _, name := range []string{"", "exyron.queue.v1.ClientService"} {
		response, err := health.Check(as(within(t), "nobody"), &grpc_health_v1.HealthCheckRequest{Service: name})
		if err != nil || response.GetStatus() != grpc_health_v1.HealthCheckResponse_SERVING {
			t.Errorf("the health of %q is %v, %v", name, response, err)
		}
	}
	// The service for workers is served only by a server that is set up for them.
	request := &grpc_health_v1.HealthCheckRequest{Service: "exyron.queue.v1.WorkerService"}
	response, err := health.Check(as(within(t), "nobody"), request)
	if err != nil || response.GetStatus() != grpc_health_v1.HealthCheckResponse_NOT_SERVING {
		t.Errorf("the health of the service for workers at a server without a store for them is %v, %v", response, err)
	}
	// The health service needs the sign-in like every call.
	_, err = health.Check(within(t), &grpc_health_v1.HealthCheckRequest{})
	wantStatus(t, err, codes.Unauthenticated, queuev1.ErrorReason_ERROR_REASON_NOT_SIGNED_IN)
	watch, err := health.Watch(within(t), &grpc_health_v1.HealthCheckRequest{})
	if err == nil {
		_, err = watch.Recv()
	}
	wantStatus(t, err, codes.Unauthenticated, queuev1.ErrorReason_ERROR_REASON_NOT_SIGNED_IN)
}

// TestHealthWithWorkers checks that a server with a store for workers says that it serves them.
func TestHealthWithWorkers(t *testing.T) {
	b := startWorkers(t, nil)
	health := grpc_health_v1.NewHealthClient(b.conn)
	for _, name := range []string{"", "exyron.queue.v1.ClientService", "exyron.queue.v1.WorkerService"} {
		response, err := health.Check(as(within(t), "nobody"), &grpc_health_v1.HealthCheckRequest{Service: name})
		if err != nil || response.GetStatus() != grpc_health_v1.HealthCheckResponse_SERVING {
			t.Errorf("the health of %q is %v, %v", name, response, err)
		}
	}
}

// TestHealthWithoutSignIn checks what the documentation tells a program to do that wants a load
// balancer to ask without a token: it says so in its Authenticator, and that lets nobody use a
// queue.
func TestHealthWithoutSignIn(t *testing.T) {
	open := start(t, func(config *Config) {
		tokens := config.Authenticate
		config.Authenticate = func(ctx context.Context, method string) (Identity, error) {
			if strings.HasPrefix(method, "/grpc.health.v1.Health/") {
				return Identity{Name: "health check"}, nil
			}
			return tokens(ctx, method)
		}
	})
	response, err := grpc_health_v1.NewHealthClient(open.conn).Check(within(t), &grpc_health_v1.HealthCheckRequest{})
	if err != nil || response.GetStatus() != grpc_health_v1.HealthCheckResponse_SERVING {
		t.Errorf("the health without a token is %v, %v", response, err)
	}
	_, err = open.client.GetJob(within(t), &queuev1.GetJobRequest{JobId: "none"})
	wantStatus(t, err, codes.Unauthenticated, queuev1.ErrorReason_ERROR_REASON_NOT_SIGNED_IN)
}

// services asks the reflection service of a server for the names of its services.
func services(ctx context.Context, conn *grpc.ClientConn) ([]string, error) {
	stream, err := grpc_reflection_v1.NewServerReflectionClient(conn).ServerReflectionInfo(ctx)
	if err != nil {
		return nil, err
	}
	// If the server has refused the stream already, Recv says why, so the error of Send is not
	// looked at.
	_ = stream.Send(&grpc_reflection_v1.ServerReflectionRequest{
		MessageRequest: &grpc_reflection_v1.ServerReflectionRequest_ListServices{},
	})
	response, err := stream.Recv()
	if err != nil {
		return nil, err
	}
	var names []string
	for _, listed := range response.GetListServicesResponse().GetService() {
		names = append(names, listed.GetName())
	}
	if err := stream.CloseSend(); err != nil {
		return nil, err
	}
	if _, err := stream.Recv(); !errors.Is(err, io.EOF) {
		return nil, err
	}
	return names, nil
}

func TestReflectionIsOff(t *testing.T) {
	off := start(t, nil)
	_, err := services(as(within(t), "all"), off.conn)
	wantCode(t, err, codes.Unimplemented)
}

func TestReflection(t *testing.T) {
	on := start(t, func(config *Config) { config.Reflection = true })
	names, err := services(as(within(t), "nobody"), on.conn)
	if err != nil || !slices.Contains(names, "exyron.queue.v1.ClientService") || !slices.Contains(names, "grpc.health.v1.Health") {
		t.Errorf("reflection lists the services %q, %v", names, err)
	}
	_, err = services(within(t), on.conn)
	wantStatus(t, err, codes.Unauthenticated, queuev1.ErrorReason_ERROR_REASON_NOT_SIGNED_IN)
}

// authority signs the certificates of a test.
type authority struct {
	certificate *x509.Certificate
	key         ed25519.PrivateKey
	pool        *x509.CertPool
}

func newAuthority(t *testing.T) *authority {
	t.Helper()
	public, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "the authority of a test"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, public, private)
	if err != nil {
		t.Fatal(err)
	}
	certificate, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(certificate)
	return &authority{certificate: certificate, key: private, pool: pool}
}

// issue returns a certificate for a name, for a server or for a client.
func (a *authority) issue(t *testing.T, name string, usage x509.ExtKeyUsage) tls.Certificate {
	t.Helper()
	public, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()),
		Subject:      pkix.Name{CommonName: name},
		DNSNames:     []string{name},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{usage},
	}
	der, err := x509.CreateCertificate(rand.Reader, template, a.certificate, public, a.key)
	if err != nil {
		t.Fatal(err)
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: private}
}

// trusting returns how a client connects that trusts the authority, and shows a certificate if
// it has one.
func (a *authority) trusting(own ...tls.Certificate) credentials.TransportCredentials {
	return credentials.NewTLS(&tls.Config{
		RootCAs:      a.pool,
		ServerName:   "exyron.test",
		Certificates: own,
		MinVersion:   tls.VersionTLS13,
	})
}

func TestTLS(t *testing.T) {
	ca := newAuthority(t)
	b := setup{dial: ca.trusting(), change: func(config *Config) {
		// With TLS the server runs on any listener, and needs no leave for that.
		config.InsecureAllowRemote = false
		config.TLS = &tls.Config{
			Certificates: []tls.Certificate{ca.issue(t, "exyron.test", x509.ExtKeyUsageServerAuth)},
			MinVersion:   tls.VersionTLS13,
		}
	}}.start(t)
	b.work("mail", map[string]exyron.Handler{"send": echo})
	response, err := b.client.Call(as(within(t), "writer"), &queuev1.CallRequest{Job: mail()})
	if err != nil || string(response.GetResultJson()) != `{"to":"Ada"}` {
		t.Errorf("the call over TLS returned %v, %v", response, err)
	}

	// A client that does not speak TLS, and one that does not trust the certificate, get nowhere.
	plain := queuev1.NewClientServiceClient(b.connect(insecure.NewCredentials()))
	_, err = plain.GetJob(as(within(t), "writer"), &queuev1.GetJobRequest{JobId: "none"})
	wantCode(t, err, codes.Unavailable)
	stranger := queuev1.NewClientServiceClient(b.connect(newAuthority(t).trusting()))
	_, err = stranger.GetJob(as(within(t), "writer"), &queuev1.GetJobRequest{JobId: "none"})
	wantCode(t, err, codes.Unavailable)
}

func TestMutualTLS(t *testing.T) {
	ca := newAuthority(t)
	shop := ca.issue(t, "shop", x509.ExtKeyUsageClientAuth)
	b := setup{dial: ca.trusting(shop), change: func(config *Config) {
		config.InsecureAllowRemote = false
		config.TLS = &tls.Config{
			Certificates: []tls.Certificate{ca.issue(t, "exyron.test", x509.ExtKeyUsageServerAuth)},
			ClientAuth:   tls.RequireAndVerifyClientCert,
			ClientCAs:    ca.pool,
			MinVersion:   tls.VersionTLS13,
		}
		// The caller is who its certificate says, and no token is needed.
		config.Authenticate = func(ctx context.Context, _ string) (Identity, error) {
			certificate, ok := ClientCertificate(ctx)
			if !ok || certificate.Subject.CommonName != "shop" {
				return Identity{}, errors.New("no certificate of a caller that is known")
			}
			return Identity{Name: "shop", Queues: []string{"mail"}, CanEnqueue: true}, nil
		}
	}}.start(t)

	response, err := b.client.Enqueue(within(t), &queuev1.EnqueueRequest{Job: mail()})
	if err != nil || response.GetJobId() == "" {
		t.Errorf("the caller with a certificate got %v, %v", response, err)
	}
	_, err = b.client.Enqueue(within(t), &queuev1.EnqueueRequest{Job: &queuev1.NewJob{Name: "bill"}})
	wantStatus(t, err, codes.PermissionDenied, queuev1.ErrorReason_ERROR_REASON_NOT_ALLOWED)

	// A certificate of the same authority for a name that the Authenticator does not know.
	other := queuev1.NewClientServiceClient(b.connect(ca.trusting(ca.issue(t, "stranger", x509.ExtKeyUsageClientAuth))))
	_, err = other.Enqueue(within(t), &queuev1.EnqueueRequest{Job: mail()})
	wantStatus(t, err, codes.Unauthenticated, queuev1.ErrorReason_ERROR_REASON_NOT_SIGNED_IN)

	// No certificate, and one that another authority signed: TLS lets neither in.
	none := queuev1.NewClientServiceClient(b.connect(ca.trusting()))
	_, err = none.Enqueue(within(t), &queuev1.EnqueueRequest{Job: mail()})
	wantCode(t, err, codes.Unavailable)
	forged := newAuthority(t).issue(t, "shop", x509.ExtKeyUsageClientAuth)
	wrong := queuev1.NewClientServiceClient(b.connect(ca.trusting(forged)))
	_, err = wrong.Enqueue(within(t), &queuev1.EnqueueRequest{Job: mail()})
	wantCode(t, err, codes.Unavailable)
	if added := b.store.added.Load(); added != 1 {
		t.Errorf("the store was asked to add %d jobs, want only that of the caller with the right certificate", added)
	}
}
