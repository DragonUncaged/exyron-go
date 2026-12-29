// Package rpc is a gRPC server through which a program in any language adds jobs, calls a job and
// waits for its result, waits for a job that exists, and reads a job. It stands on an
// [exyron.Client], and so on any store.
//
// The definition of the service is in proto/exyron/queue/v1/queue.proto of this module. Generate
// a client from it for the language of the caller. The Go code for it is in the package queuev1.
//
// The jobs are still run by workers that reach the store themselves: a [exyron.Worker] of this
// library, or one of the Node version. A service for workers in other languages does not exist
// yet.
//
// # Starting a server
//
//	client, err := exyron.NewClient(store, exyron.ClientConfig{})
//	...
//	server, err := rpc.NewServer(client, rpc.Config{
//		Authenticate: rpc.Tokens(map[string]rpc.Identity{
//			token: {Name: "shop", Queues: []string{"mail"}, CanEnqueue: true},
//		}),
//		TLS: tlsConfig,
//	})
//	...
//	err = server.ListenAndRun(ctx, ":50051")
//
// [Server.Run] serves until its context is over and then stops in order: see there.
//
// # Sign-in
//
// A server does not run without an [Authenticator], and none in this package lets everyone in.
// It is asked about every call, and its answer, an [Identity], says which queues the caller may
// use and whether it may add jobs. The zero Identity may do nothing.
//
// A caller adds a job only to a queue that it may use, and only if it may add jobs. It reads and
// awaits a job only in a queue that it may use. A job in another queue looks to it exactly like
// one that does not exist: the same status, text and detail. If the answer were PERMISSION_DENIED,
// a caller could find out by reading which IDs are taken, and so whether a job of another program
// is there.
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
// RESOURCE_EXHAUSTED.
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
//	INVALID_ARGUMENT     ERROR_REASON_INVALID_JOB        a job cannot be added; field names the field
//	ALREADY_EXISTS       ERROR_REASON_JOB_EXISTS         the store has a job with this ID
//	NOT_FOUND            ERROR_REASON_JOB_NOT_FOUND      no such job, or it is in a queue of others
//	FAILED_PRECONDITION  ERROR_REASON_JOB_FAILED         the job ended without success; job_error says why
//	FAILED_PRECONDITION  ERROR_REASON_FORMAT_MISMATCH    the store holds another version of the format
//	DEADLINE_EXCEEDED    ERROR_REASON_WAIT_ENDED         the caller stopped waiting; so does CANCELLED
//	UNAVAILABLE          ERROR_REASON_STORE_UNAVAILABLE  the store did not answer, or is closed
//	UNAVAILABLE          ERROR_REASON_SERVER_STOPPING    the server stops; ask another one
//	UNAUTHENTICATED      ERROR_REASON_NOT_SIGNED_IN      the server does not know the caller
//	PERMISSION_DENIED    ERROR_REASON_NOT_ALLOWED        the caller may not add jobs, or not to this queue
//	RESOURCE_EXHAUSTED   ERROR_REASON_BATCH_TOO_LARGE    more jobs than one call may have
//	RESOURCE_EXHAUSTED   ERROR_REASON_TOO_MANY_WAITING   no more calls may wait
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
// "exyron.queue.v1.ClientService" while the server runs, and NOT_SERVING once it stops. It does
// not say whether the store can be reached: the stores have no call that only asks that.
// Reflection is off unless the Config turns it on. Both need the sign-in.
package rpc
