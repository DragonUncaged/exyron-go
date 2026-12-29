// Package rpc is a gRPC server through which a program in any language uses a queue. It adds
// jobs, calls a job and waits for its result, waits for a job that exists, and reads a job. It
// can also run jobs: it fetches them, renews its claims on them, and says what happened in each
// run. The first part stands on an [exyron.Client] and the second on the store, so both work with
// any store.
//
// The definition of the two services is in proto/exyron/queue/v1/queue.proto of this module.
// Generate a client from it for the language of the caller. The Go code for it is in the package
// queuev1.
//
// A stream on which a worker gets its jobs as they arrive is not there yet: a worker asks with
// single calls.
//
// # Starting a server
//
//	client, err := exyron.NewClient(store, exyron.ClientConfig{})
//	...
//	server, err := rpc.NewServer(client, rpc.Config{
//		Authenticate: rpc.Tokens(map[string]rpc.Identity{
//			token: {Name: "shop", Queues: []string{"mail"}, CanEnqueue: true},
//		}),
//		TLS:         tlsConfig,
//		WorkerStore: store, // only if workers run jobs through this server
//	})
//	...
//	err = server.ListenAndRun(ctx, ":50051")
//
// [Server.Run] serves until its context is over and then stops in order: see there.
//
// # Workers
//
// With a WorkerStore in the [Config], which has to be the store of the client, the server has the
// WorkerService. A worker calls FetchJobs for the jobs of a queue, RenewJobs every 20 seconds for
// the claims that it holds, and FinishJob once for each run, with a success, a failure, or to give
// the job back. What becomes of a job after a failure is decided here, by the rules that a
// [exyron.Worker] follows, see [exyron.FailureAfter]. Without a WorkerStore these methods return
// UNIMPLEMENTED.
//
// A claim that is lost is an answer and not a status: RenewJobs returns the ID of its job, and
// FinishJob says OUTCOME_STATE_CLAIM_LOST. It is an ordinary event, and sending the call again
// cannot help. After a FinishJob whose answer got lost, the same call says the same, which then
// means that the first one worked.
//
// Such a worker cannot keep its queues moving, so the server does while it runs. It moves the jobs
// that are due to their queues, for all queues. It puts back the jobs whose claims nobody renewed,
// for the queues that workers call it for, until five minutes after the last call.
//
// Missing for these workers: the server does not end a run that takes longer than its timeout,
// which the worker has to keep. It tells no [exyron.Event] about their runs, and no
// [exyron.Middleware] wraps them.
//
// # Sign-in
//
// A server does not run without an [Authenticator], and none in this package lets everyone in.
// It is asked about every call, and its answer, an [Identity], says which queues the caller may
// use, whether it may add jobs, and whether it may run jobs. The zero Identity may do nothing.
//
// A caller adds a job only to a queue that it may use, and only if it may add jobs. It reads and
// awaits a job only in a queue that it may use. A job in another queue looks to it exactly like
// one that does not exist: the same status, text and detail. If the answer were PERMISSION_DENIED,
// a caller could find out by reading which IDs are taken, and so whether a job of another program
// is there.
//
// A worker fetches jobs only from a queue that it may use, and only if it may run jobs. The same
// holds for every claim that it renews or ends. A claim names its queue, and the server checks
// that against the stored job: a claim that names another queue than the one its job is in counts
// as lost, like one with the token of another job. The server does not leave that to the store,
// which can be one that does not know such a claim.
//
// A caller that may add jobs can still learn that an ID is taken. All queues of a store share
// their IDs, so adding a job returns ALREADY_EXISTS for an ID that a job has in any queue, also in
// one that this caller may not use. It learns nothing else about that job. Where it matters that
// others cannot learn of a job, add it without an ID, so that one is made for it, or give it an
// ID that cannot be guessed.
//
// [Tokens] signs callers in by a token each, and [ClientCertificate] gives an Authenticator of
// your own the certificate of the caller. Compare tokens with [SameToken].
//
// # TLS
//
// Set the TLS of the [Config], also for mutual TLS. A server without it sends everything as it
// is, tokens included, and so runs only on a loopback address or a Unix socket. For any other
// listener Run returns an error, unless the Config has InsecureAllowRemote, which is for a server
// behind something that does the encryption.
//
// # Limits
//
// The Config limits the size of a request, the jobs of one EnqueueBatch, and the calls that wait
// for jobs at the same time. Each has a default, and a call that passes one gets
// RESOURCE_EXHAUSTED. For workers it limits the claims of one RenewJobs and the calls of FetchJobs
// that wait at the same time, which are counted apart from the other calls that wait, so that
// callers cannot keep out the workers that make their results. A FetchJobs that asks for more
// jobs or for a longer wait than the Config allows gets what is allowed. It also limits for how
// many queues the server puts back the jobs of workers that are gone: at that limit a FetchJobs
// for one more queue is refused, and RenewJobs and FinishJob are not.
//
// A call that waits holds one goroutine of gRPC, its request, and a place in a map, and all of
// that is freed when its caller leaves. With a store that is an [exyron.JobWaiter], like both
// stores of this library, a call asks the store nothing while it waits. With any other store it
// reads its job once a second.
//
// # Statuses
//
// Every status that the service makes has one detail, an ErrorDetail of the definition, which
// says in an enum what happened, so that no caller has to read the text.
//
//	INVALID_ARGUMENT     ERROR_REASON_INVALID_JOB         a job cannot be added; field names the field
//	INVALID_ARGUMENT     ERROR_REASON_INVALID_REQUEST     a request of a worker cannot be used; field names the field
//	ALREADY_EXISTS       ERROR_REASON_JOB_EXISTS          the store has a job with this ID
//	NOT_FOUND            ERROR_REASON_JOB_NOT_FOUND       no such job, or it is in a queue of others
//	FAILED_PRECONDITION  ERROR_REASON_JOB_FAILED          the job ended without success; job_error says why
//	FAILED_PRECONDITION  ERROR_REASON_FORMAT_MISMATCH     the store holds another version of the format
//	DEADLINE_EXCEEDED    ERROR_REASON_WAIT_ENDED          the caller stopped waiting; so does CANCELLED
//	UNAVAILABLE          ERROR_REASON_STORE_UNAVAILABLE   the store did not answer, or is closed
//	UNAVAILABLE          ERROR_REASON_SERVER_STOPPING     the server stops; ask another one
//	UNAUTHENTICATED      ERROR_REASON_NOT_SIGNED_IN       the server does not know the caller
//	PERMISSION_DENIED    ERROR_REASON_NOT_ALLOWED         the caller may not add or run jobs, or not in this queue
//	RESOURCE_EXHAUSTED   ERROR_REASON_BATCH_TOO_LARGE     more jobs or claims than one call may have
//	RESOURCE_EXHAUSTED   ERROR_REASON_TOO_MANY_WAITING    no more calls may wait
//	RESOURCE_EXHAUSTED   ERROR_REASON_TOO_MANY_QUEUES     the server looks after no more queues for workers
//	UNIMPLEMENTED        ERROR_REASON_WORKERS_NOT_SERVED  the server is not set up for workers
//
// What the store says about itself is not sent to callers. They get a fixed text, and the error
// goes to OnError of the Config.
//
// # A wait that is cut off
//
// The deadline of a Call limits the wait and not the job. Call sends the ID of its job in the
// response header [JobIDHeader] as soon as the store has the job, before it waits. A caller whose
// deadline ends reads the ID there, and AwaitJob waits for the same job again.
//
// A handler that waits for a job keeps its slot. If all slots of a queue wait for jobs of that
// same queue, nothing goes on. [exyron.Task.Call] refuses such a call in a Go handler. This server
// cannot: it does not see whether its caller is a handler.
//
// # Health and reflection
//
// The server has the health service of gRPC. It says SERVING for "" and for
// "exyron.queue.v1.ClientService" while the server runs, and NOT_SERVING once it stops. For
// "exyron.queue.v1.WorkerService" it says SERVING only with a WorkerStore. It does not say whether
// the store can be reached: the stores have no call that only asks that.
// Reflection is off unless the Config turns it on. Both need the sign-in.
package rpc
