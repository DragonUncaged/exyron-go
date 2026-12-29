package rpc

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/reflection"
	"google.golang.org/grpc/status"

	"github.com/DragonUncaged/exyron-go"
	"github.com/DragonUncaged/exyron-go/rpc/queuev1"
)

// The defaults of a [Config].
const (
	// DefaultMaxMessageBytes is the largest request that a server takes unless its Config says
	// otherwise: 4 MiB, which is what gRPC takes by itself.
	DefaultMaxMessageBytes = 4 << 20
	// DefaultMaxBatchJobs is how many jobs one EnqueueBatch may have unless the Config says
	// otherwise.
	DefaultMaxBatchJobs = 1000
	// DefaultMaxWaitingCalls is how many calls may wait for jobs at once unless the Config says
	// otherwise.
	DefaultMaxWaitingCalls = 1000
	// DefaultStopTimeout is how long a server that stops lets its calls end unless the Config
	// says otherwise.
	DefaultStopTimeout = 5 * time.Second
	// DefaultMaxFetchJobs is how many jobs one FetchJobs hands out at most unless the Config says
	// otherwise.
	DefaultMaxFetchJobs = 100
	// DefaultMaxFetchWait is how long one FetchJobs waits for jobs at most unless the Config says
	// otherwise.
	DefaultMaxFetchWait = 30 * time.Second
	// DefaultMaxWaitingFetches is how many calls of FetchJobs may wait at once unless the Config
	// says otherwise.
	DefaultMaxWaitingFetches = 1000
	// DefaultMaxRenewClaims is how many claims one RenewJobs may have unless the Config says
	// otherwise.
	DefaultMaxRenewClaims = 1000
	// DefaultMaxWorkerQueues is for how many queues the server does the regular work of workers
	// at the same time unless the Config says otherwise.
	DefaultMaxWorkerQueues = 1000
)

// Config says how a [Server] works. Only Authenticate has to be set.
type Config struct {
	// Authenticate decides who a caller is, for every call. It has to be set: a server does not
	// run without sign-in. See [Authenticator], and [Tokens] for one that is ready to use.
	Authenticate Authenticator

	// TLS makes the server speak TLS, which every server that is reached over a network
	// should. It needs a certificate: in Certificates, or from GetCertificate or
	// GetConfigForClient. The server takes TLS 1.2 and later unless MinVersion says otherwise.
	//
	// For mutual TLS, set ClientAuth to tls.RequireAndVerifyClientCert and ClientCAs to those
	// who sign the certificates of the callers. [ClientCertificate] then gives the Authenticator
	// the certificate of the caller.
	//
	// Without TLS, everything goes over the wire as it is, the tokens of the callers
	// included, and the server listens only where no other machine reaches it: see
	// InsecureAllowRemote.
	TLS *tls.Config

	// InsecureAllowRemote lets a server without TLS listen on an address that other machines
	// reach. Without it, such a server runs only on a loopback address, like 127.0.0.1 or
	// [::1], or on a Unix socket, and [Server.Run] returns an error for any other listener.
	//
	// Set it only if something in front of the server does the encryption, like a proxy or
	// a service mesh, and nothing else reaches the port.
	InsecureAllowRemote bool

	// MaxMessageBytes is the largest request that the server takes. A larger one is refused with
	// RESOURCE_EXHAUSTED before it is read in full. Zero means [DefaultMaxMessageBytes].
	//
	// A caller is signed in after its request is read, so one that the server does not know can
	// make it read this much for each call.
	MaxMessageBytes int

	// MaxBatchJobs is how many jobs one EnqueueBatch may have. Zero means
	// [DefaultMaxBatchJobs].
	MaxBatchJobs int

	// MaxWaitingCalls is how many calls may wait for jobs at the same time, with Call and
	// AwaitJob. One more is refused with RESOURCE_EXHAUSTED, and a Call then adds no job. Zero
	// means [DefaultMaxWaitingCalls].
	//
	// A call that waits holds a goroutine and its request. With a store that is no
	// [exyron.JobWaiter], it also reads its job once a second.
	MaxWaitingCalls int

	// StopTimeout is how long [Server.Run] lets the calls end after its context is over. Calls
	// that still run then are cut off. Zero means [DefaultStopTimeout].
	StopTimeout time.Duration

	// WorkerStore turns on the WorkerService, through which programs that do not reach the store
	// run jobs. It has to be the store that the client was made with. With nil the server is not
	// set up for workers, and every method of that service returns UNIMPLEMENTED with
	// ERROR_REASON_WORKERS_NOT_SERVED.
	//
	// The server cannot check that it is the same store, since a client does not show its own.
	// With another one, callers add their jobs to one store and workers fetch from the other. No
	// worker of this server then runs a job that was added through it, a Call waits for a result
	// that does not come, and GetJob does not find the jobs that the workers run.
	//
	// While the server runs, it also does the regular work for this store that a [exyron.Worker]
	// does: it moves the jobs that are due to their queues, and for the queues that workers call
	// it for, it puts back the jobs of workers that are gone, see MaxWorkerQueues. The store
	// still belongs to the caller, who closes it after [Server.Run] has returned.
	WorkerStore exyron.Storage

	// MaxFetchJobs is how many jobs one FetchJobs hands out at most. A worker that asks for more
	// gets this many. Zero means [DefaultMaxFetchJobs].
	//
	// All of them travel in one response, with their payloads, and a caller takes no response
	// that is larger than its own limit, which is 4 MiB in most libraries of gRPC. The jobs of a
	// response that the caller does not take stay claimed for a minute.
	MaxFetchJobs int

	// MaxFetchWait is how long one FetchJobs waits at most if no job is ready. A worker that asks
	// for longer waits this long. Zero means [DefaultMaxFetchWait]. Keep it below the time after
	// which something between the callers and the server cuts off a call that says nothing.
	MaxFetchWait time.Duration

	// MaxWaitingFetches is how many calls of FetchJobs may wait at the same time. One more is
	// refused with RESOURCE_EXHAUSTED, and claims nothing. Zero means [DefaultMaxWaitingFetches].
	//
	// It is a limit of its own, apart from MaxWaitingCalls, so that the callers that wait for
	// results cannot keep out the workers that make them. A call that waits holds a goroutine.
	// With a store that is no [exyron.Waiter], it also asks the store up to once a second.
	MaxWaitingFetches int

	// MaxRenewClaims is how many claims one RenewJobs may have. More are refused with
	// RESOURCE_EXHAUSTED, and none is renewed. Zero means [DefaultMaxRenewClaims]. The server
	// reads the job of each claim, to check its queue, so a call costs the store that many reads
	// and one more call. The store for Redis checks the queues too, with one more round trip.
	MaxRenewClaims int

	// MaxWorkerQueues is for how many queues the server puts back the jobs of workers that are
	// gone at the same time. It learns of a queue from the calls of workers, and lets go of it
	// five minutes after the last one. Zero means [DefaultMaxWorkerQueues].
	//
	// At the limit, a FetchJobs for one more queue is refused with RESOURCE_EXHAUSTED and
	// ERROR_REASON_TOO_MANY_QUEUES, and claims nothing: the server would hand out jobs that it
	// does not put back when their worker is gone. For a queue that it looks after already,
	// everything goes on. RenewJobs and FinishJob are never refused for this. A claim on a job of
	// one more queue is renewed and ended as always, but the server does not begin to look after
	// that queue, so the job of a worker that is gone is put back by another program that works
	// for the queue, or by this server once it has room and a worker fetches from the queue.
	//
	// Each queue costs the store one call every 30 seconds, and a caller that may run the jobs
	// of every queue can name as many queues as it likes.
	MaxWorkerQueues int

	// Reflection turns on the reflection service of gRPC, with which tools like grpcurl list the
	// methods and read the definition. It is off unless this is set, and it needs the sign-in
	// like every other call.
	Reflection bool

	// Options are passed on to the gRPC server, for what this Config has no field for: keepalive,
	// a limit for the streams of a connection, a stats handler, interceptors.
	//
	// Add interceptors with grpc.ChainUnaryInterceptor and grpc.ChainStreamInterceptor. They run
	// after the sign-in, so [IdentityFromContext] tells them who calls. The single places of
	// grpc.UnaryInterceptor and grpc.StreamInterceptor are taken by the sign-in, which has to
	// come first, and [NewServer] returns an error if an option fills one.
	//
	// What the server sets itself comes last and wins: the size of a request, and the
	// credentials. So credentials among the options are not used. Set TLS above.
	Options []grpc.ServerOption

	// OnError is told about the errors of the store that a caller is not shown: the caller gets
	// UNAVAILABLE with a fixed text, and this function the error. It is called by the goroutine
	// of the call, so it should not take long. ctx is that of the call, and [IdentityFromContext]
	// and grpc.Method tell who called what. It may be nil.
	//
	// It is also told when the regular work for the WorkerStore fails, or when jobs that were
	// claimed for a worker that left cannot be given back. The first has no caller in its ctx.
	OnError func(ctx context.Context, err error)
}

// Server serves the two services of the definition exyron.queue.v1 over gRPC. Through the
// ClientService, on top of an [exyron.Client], a program in any language adds jobs, calls a job
// and waits for the result, waits for a job that exists, and reads a job. Through the
// WorkerService, if the [Config] has a WorkerStore, a program in any language runs jobs: it
// fetches them, renews its claims on them, and says what happened in each run.
//
// It serves the health service of gRPC too, and reflection if the Config turns it on.
type Server struct {
	config   Config // with the defaults filled in
	grpc     *grpc.Server
	health   *health.Server
	waiting  *calls   // the calls that wait for a job to end
	fetching *calls   // the calls of workers that wait for jobs to run
	streams  *calls   // the streams, which are those of health and of reflection
	keeper   *keeper  // the regular work for the WorkerStore; nil without one
	waits    *pending // what Run waits for when the server stops, besides the calls
	started  atomic.Bool
}

// NewServer returns a server for a client. It does not listen yet, and it does not use the
// store. The client and its store still belong to the caller, who closes the store after
// [Server.Run] has returned.
//
// It returns an error if the client is nil, if there is no Authenticate, if a limit is
// negative, if the TLS has no certificate, or if an option cannot be used.
func NewServer(client *exyron.Client, config Config) (*Server, error) {
	switch {
	case client == nil:
		return nil, errors.New("a server needs a client")
	case config.Authenticate == nil:
		return nil, errors.New("a server needs Authenticate: it does not run without sign-in")
	case config.MaxMessageBytes < 0, config.MaxBatchJobs < 0, config.MaxWaitingCalls < 0, config.StopTimeout < 0,
		config.MaxFetchJobs < 0, config.MaxFetchWait < 0, config.MaxWaitingFetches < 0, config.MaxRenewClaims < 0,
		config.MaxWorkerQueues < 0:
		return nil, errors.New("a limit of the server is negative")
	case config.TLS != nil && len(config.TLS.Certificates) == 0 && config.TLS.GetCertificate == nil && config.TLS.GetConfigForClient == nil:
		return nil, errors.New("the TLS of the server has no certificate")
	}
	if config.MaxMessageBytes == 0 {
		config.MaxMessageBytes = DefaultMaxMessageBytes
	}
	if config.MaxBatchJobs == 0 {
		config.MaxBatchJobs = DefaultMaxBatchJobs
	}
	if config.MaxWaitingCalls == 0 {
		config.MaxWaitingCalls = DefaultMaxWaitingCalls
	}
	if config.StopTimeout == 0 {
		config.StopTimeout = DefaultStopTimeout
	}
	if config.MaxFetchJobs == 0 {
		config.MaxFetchJobs = DefaultMaxFetchJobs
	}
	if config.MaxFetchWait == 0 {
		config.MaxFetchWait = DefaultMaxFetchWait
	}
	if config.MaxWaitingFetches == 0 {
		config.MaxWaitingFetches = DefaultMaxWaitingFetches
	}
	if config.MaxRenewClaims == 0 {
		config.MaxRenewClaims = DefaultMaxRenewClaims
	}
	if config.MaxWorkerQueues == 0 {
		config.MaxWorkerQueues = DefaultMaxWorkerQueues
	}
	s := &Server{
		config:   config,
		health:   health.NewServer(),
		waiting:  newCalls(config.MaxWaitingCalls),
		fetching: newCalls(config.MaxWaitingFetches),
		streams:  newCalls(0),
		waits:    &pending{},
	}
	transport := insecure.NewCredentials()
	if config.TLS != nil {
		transport = credentials.NewTLS(config.TLS)
	}
	options := append([]grpc.ServerOption{}, config.Options...)
	options = append(options,
		grpc.MaxRecvMsgSize(config.MaxMessageBytes),
		grpc.Creds(transport),
		grpc.UnaryInterceptor(s.unary),
		grpc.StreamInterceptor(s.stream),
		grpc.UnknownServiceHandler(unknown),
	)
	made, err := newGRPC(options)
	if err != nil {
		return nil, err
	}
	s.grpc = made
	report := reporter{onError: config.OnError}
	queuev1.RegisterClientServiceServer(s.grpc, &service{
		reporter: report,
		client:   client,
		waiting:  s.waiting,
		maxBatch: config.MaxBatchJobs,
	})
	// The service for workers is there in every server, so that a server without a store for it
	// can say so to a caller that it knows, in place of the answer for a method that is unknown.
	remote := &workers{
		reporter: report,
		fetching: s.fetching,
		waits:    s.waits,
		maxJobs:  config.MaxFetchJobs,
		maxWait:  config.MaxFetchWait,
		maxRenew: config.MaxRenewClaims,
	}
	serving := grpc_health_v1.HealthCheckResponse_NOT_SERVING
	if config.WorkerStore != nil {
		s.keeper = newKeeper(config.WorkerStore, report.report, config.MaxWorkerQueues)
		remote.store, remote.keeper = config.WorkerStore, s.keeper
		remote.waiter, _ = config.WorkerStore.(exyron.Waiter)
		serving = grpc_health_v1.HealthCheckResponse_SERVING
	}
	queuev1.RegisterWorkerServiceServer(s.grpc, remote)
	grpc_health_v1.RegisterHealthServer(s.grpc, s.health)
	s.health.SetServingStatus(queuev1.ClientService_ServiceDesc.ServiceName, grpc_health_v1.HealthCheckResponse_SERVING)
	s.health.SetServingStatus(queuev1.WorkerService_ServiceDesc.ServiceName, serving)
	if config.Reflection {
		reflection.Register(s.grpc)
	}
	return s, nil
}

// newGRPC makes the gRPC server. gRPC panics if two options fill the place of the one
// interceptor, which is how the server learns that an option of the Config took it.
func newGRPC(options []grpc.ServerOption) (made *grpc.Server, err error) {
	defer func() {
		if r := recover(); r != nil {
			made, err = nil, fmt.Errorf("the options of the server cannot be used: %v; "+
				"add interceptors with grpc.ChainUnaryInterceptor and grpc.ChainStreamInterceptor", r)
		}
	}()
	return grpc.NewServer(options...), nil
}

// ListenAndRun listens on a TCP address, like "127.0.0.1:50051", and runs the server there
// until ctx is over. See [Server.Run].
func (s *Server) ListenAndRun(ctx context.Context, address string) error {
	var listen net.ListenConfig
	listener, err := listen.Listen(ctx, "tcp", address)
	if err != nil {
		return fmt.Errorf("listen on %q: %w", address, err)
	}
	return s.Run(ctx, listener)
}

// Run serves the calls that come in through the listener until ctx is over, and then stops. It
// closes the listener in every case.
//
// # Stopping
//
//  1. It takes no more connections, and the health service says NOT_SERVING.
//  2. Calls that wait for a job end with UNAVAILABLE, and their ErrorDetail has the reason
//     ERROR_REASON_SERVER_STOPPING and the ID of the job. A caller goes on with AwaitJob at
//     another server of the same store. No job is lost or changed: a job that a Call has added
//     stays where it is, and its worker goes on.
//  3. Calls of FetchJobs that wait end in the same way, and have claimed nothing. One that had
//     claimed jobs just then returns them to its caller, or gives them back to their queue if
//     the caller has left.
//  4. The regular work for the WorkerStore ends.
//  5. All other calls run to their end, for up to StopTimeout. Those that still run then are cut
//     off, and Run returns an error.
//
// The claims that workers hold are not touched. A worker renews them and ends them at another
// server of the same store. If there is none, they are lost after a minute, like those of a
// worker that is gone, and their jobs run again.
//
// It returns nil after a stop in which every call came to its end. A server runs once: Run
// returns an error at once if it was called before.
//
// It returns an error at once, and serves nothing, for a listener that other machines reach if
// the server has no TLS, unless the [Config] has InsecureAllowRemote.
func (s *Server) Run(ctx context.Context, listener net.Listener) error {
	if listener == nil {
		return errors.New("the server needs a listener")
	}
	if s.started.Swap(true) {
		_ = listener.Close()
		return errors.New("the server was started before; make a new one")
	}
	if s.config.TLS == nil && !s.config.InsecureAllowRemote {
		if err := checkLocal(listener.Addr()); err != nil {
			s.grpc.Stop()
			_ = listener.Close()
			return err
		}
	}
	// The regular work has the values of ctx and its own end, which stop decides on.
	keeping, endKeeping := context.WithCancel(context.WithoutCancel(ctx))
	defer endKeeping()
	if s.keeper != nil {
		s.keeper.start(keeping, s.waits)
	}
	served := make(chan error, 1)
	go func() { served <- s.grpc.Serve(listener) }()
	var failed error
	serving := true
	select {
	case failed = <-served:
		serving = false
	case <-ctx.Done():
	}
	cut := s.stop(endKeeping)
	if serving {
		// After a stop gRPC returns nil, or ErrServerStopped if the stop came before it had begun.
		if err := <-served; err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			failed = err
		}
	}
	switch {
	case failed != nil:
		return fmt.Errorf("serve: %w", failed)
	case cut:
		return fmt.Errorf("calls still ran %v after the server was told to stop, and were cut off", s.config.StopTimeout)
	}
	return nil
}

// stop ends the server, and reports whether it had to cut calls off. endKeeping ends the regular
// work for the WorkerStore.
func (s *Server) stop(endKeeping context.CancelFunc) (cut bool) {
	s.health.Shutdown()
	graceful := make(chan struct{})
	go func() {
		defer close(graceful)
		s.grpc.GracefulStop()
		// gRPC does not wait for a call whose caller has left. A FetchJobs can still have jobs
		// to give back then, and the regular work can be in the middle of a call of the store.
		<-s.waits.done()
	}()
	s.waiting.stop()
	s.fetching.stop()
	s.streams.stop()
	endKeeping()
	timeout := time.NewTimer(s.config.StopTimeout)
	defer timeout.Stop()
	select {
	case <-graceful:
		return false
	case <-timeout.C:
	}
	s.grpc.Stop()
	// The calls have lost their connections now. One more second lets them notice, so that
	// none uses the store after Run has returned unless it does not look at its context.
	again := time.NewTimer(time.Second)
	defer again.Stop()
	select {
	case <-graceful:
	case <-again.C:
	}
	return true
}

// checkLocal returns an error for an address that other machines can reach.
func checkLocal(address net.Addr) error {
	switch a := address.(type) {
	case *net.TCPAddr:
		if a.IP.IsLoopback() {
			return nil
		}
	case *net.UnixAddr:
		return nil
	}
	return fmt.Errorf("the server has no TLS, and its listener is on %v, which is no loopback address and no Unix socket: "+
		"everything, the tokens of the callers included, would go over the network as it is; "+
		"set TLS in the Config, or InsecureAllowRemote if something in front of the server does the encryption", address)
}

// signIn asks the Authenticator who makes a call, and returns the context that has the answer.
func (s *Server) signIn(ctx context.Context, method string) (context.Context, error) {
	identity, err := s.config.Authenticate(ctx, method)
	if err != nil {
		if chosen, ok := status.FromError(err); ok && chosen.Code() != codes.OK {
			return nil, chosen.Err()
		}
		return nil, notSignedIn()
	}
	return withIdentity(ctx, identity), nil
}

// unary runs around every call with one request and one response, before any other interceptor.
func (s *Server) unary(ctx context.Context, request any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	ctx, err := s.signIn(ctx, info.FullMethod)
	if err != nil {
		return nil, err
	}
	return handler(ctx, request)
}

// stream runs around every call that is a stream, before any other interceptor. The service of
// this package has none, but health has one, and reflection, and a stream would keep the server
// from stopping. So the server ends them when it stops.
func (s *Server) stream(srv any, stream grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
	ctx, err := s.signIn(stream.Context(), info.FullMethod)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	leave, err := s.streams.enter(cancel)
	if err != nil {
		return stopping()
	}
	defer leave()
	err = handler(srv, &signedIn{ServerStream: stream, ctx: ctx})
	if err != nil && errors.Is(context.Cause(ctx), errStopping) {
		return stopping()
	}
	return err
}

// signedIn is a stream whose context has the caller, and ends when the server stops.
type signedIn struct {
	grpc.ServerStream

	ctx context.Context // gRPC asks a stream for its context, so the stream has to hold it
}

// Context returns the context of the stream.
func (s *signedIn) Context() context.Context { return s.ctx }

// unknown answers a call of a method that the server does not have. Without it, gRPC would
// answer such a call before the sign-in, and a caller that the server does not know could find
// out which services it has.
func unknown(_ any, stream grpc.ServerStream) error {
	method, _ := grpc.Method(stream.Context())
	return status.Errorf(codes.Unimplemented, "the server has no method %s", method)
}
