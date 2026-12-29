# rpc

A gRPC server through which a program in any language adds jobs, calls a job and waits for its result, waits for a job that exists, and reads a job. It stands on an `exyron.Client`, so it works with every store.

The jobs are still run by workers that reach the store themselves, in Go or in Node. **A service for workers in other languages does not exist yet**, and neither does a test with a caller that is not written in Go.

It is a module of its own, so that only programs that use it need gRPC.

## Starting a server

```go
client, err := exyron.NewClient(store, exyron.ClientConfig{})
if err != nil {
	log.Fatal(err)
}
server, err := rpc.NewServer(client, rpc.Config{
	Authenticate: rpc.Tokens(map[string]rpc.Identity{
		os.Getenv("SHOP_TOKEN"): {Name: "shop", Queues: []string{"mail"}, CanEnqueue: true},
	}),
	TLS: tlsConfig,
})
if err != nil {
	log.Fatal(err)
}
log.Fatal(server.ListenAndRun(ctx, ":50051"))
```

`Run` and `ListenAndRun` serve until `ctx` is over, and then stop in order, see below. `Example` in `example_test.go` is a whole program with a worker and a caller.

## Calling it from another language

The definition is [proto/exyron/queue/v1/queue.proto](proto/exyron/queue/v1/queue.proto). Generate a client from it with the tools of your language. Its comments say what each method and each field does, and are the reference for callers.

| Method | What it does |
| --- | --- |
| `Enqueue` | Adds one job and returns its id. |
| `EnqueueBatch` | Adds several jobs, which may be for different queues. |
| `Call` | Adds one job, waits until it has ended, and returns its result. |
| `AwaitJob` | Waits for a job that exists, and returns its result. |
| `GetJob` | Returns a job as it is now. |

What a caller has to know:

- **Payloads and results are JSON, in fields of bytes.** The server stores them as they are.
- **The token goes in the metadata `authorization`, as `Bearer <token>`**, if the server uses `rpc.Tokens`.
- **Give a job an id if you may send the request again.** The same id is never added twice: the second try gets `ALREADY_EXISTS`, which then means that the first one worked. Without an id, each try makes another job.
- **The deadline of `Call` and `AwaitJob` limits the wait, not the job.** `Call` sends the id of its job in the response header `exyron-job-id-bin` as soon as the job is stored. When the deadline ends, read the id there and go on with `AwaitJob`.
- **A handler should not call a job of the queue it works for.** It keeps its slot while it waits, and if all slots wait, nothing goes on. The Go library refuses such a call in a Go handler. The server cannot, because it does not see whether its caller is a handler.

Not every field of a stored job can be set when a job is added. Left out are the fields that only the Node version acts on: `cron`, `schema_version`, `workflow_id`, `step_id`, `parent_job_id`, `trace_id` and `span_id`. The Go library has no option for them either, and they can be added later without breaking a caller. `GetJob` returns them. The stack of an error is not sent at all.

`tenant_id`, `idempotency_key` and `deadline` are stored and given back, and nothing acts on them: no tenant is kept from the jobs of another, a second job with the same key is added like any other, and a job is not given up when its deadline has passed.

## Sign-in

A server does not run without an `Authenticator`, and this package has none that lets everyone in. It is asked about every call, with the context and the full name of the method, and answers with an `Identity`:

```go
type Identity struct {
	Name       string   // for logs and middleware
	Queues     []string // the queues that the caller may use
	AllQueues  bool     // every queue
	CanEnqueue bool     // whether it may add jobs
}
```

The zero value may do nothing. The rules, which hold for every method and are tested for each one that the definition has:

- A caller that is not signed in gets `UNAUTHENTICATED`. That includes the health service, reflection, and methods that the server does not have, so that a stranger cannot find out what it serves.
- `Enqueue`, `EnqueueBatch` and `Call` need `CanEnqueue` and the queue of every job. Otherwise they return `PERMISSION_DENIED` and add nothing.
- `AwaitJob` and `GetJob` need the queue of the job. **A job in another queue looks exactly like a job that does not exist:** `NOT_FOUND`, with the same text and detail. If it were `PERMISSION_DENIED`, a caller could find out by reading which ids are taken, and so whether another program has a certain job.

**A caller that may add jobs can still learn that an id is taken.** All queues of a store share their ids. So `Enqueue`, `EnqueueBatch` and `Call` return `ALREADY_EXISTS` for an id that a job has in any queue, also in one that this caller may not use. It learns nothing else about that job. Where it matters that others cannot learn of a job, add it without an id, so that one is made for it, or give it an id that cannot be guessed.

`rpc.Tokens` signs callers in by a token each. For anything else write an `Authenticator`: `rpc.BearerToken` reads the token of the caller, `rpc.SameToken` compares two tokens in a time that does not tell where they differ, and `rpc.ClientCertificate` gives the certificate of a caller that mutual TLS has checked. An error means that the caller is not let in, and its text is not sent to the caller.

A load balancer that checks the health can often not sign in. To let it ask, return the zero `Identity` for the methods that start with `/grpc.health.v1.Health/`.

A caller is signed in after its request is read. So a caller that the server does not know can make it read one request of up to `MaxMessageBytes` for each call.

## TLS

- **Set `TLS` in the `Config`** for every server that is reached over a network. For mutual TLS set `ClientAuth` and `ClientCAs` in it.
- **Without TLS the server runs only on a loopback address or a Unix socket.** Everything would go over the wire as it is, the tokens included. For any other listener `Run` returns an error and serves nothing.
- **`InsecureAllowRemote` lifts that**, for a server behind a proxy or a service mesh that does the encryption. Nothing else should reach its port.

Credentials that are passed in `Options` are not used: the server would not know of them, and take the listener for plaintext.

## Limits

| Setting | Default | A call that passes it |
| --- | --- | --- |
| `MaxMessageBytes` | 4 MiB | `RESOURCE_EXHAUSTED` from gRPC itself, without a detail |
| `MaxBatchJobs` | 1000 | `RESOURCE_EXHAUSTED`, `ERROR_REASON_BATCH_TOO_LARGE`; nothing is added |
| `MaxWaitingCalls` | 1000 | `RESOURCE_EXHAUSTED`, `ERROR_REASON_TOO_MANY_WAITING`; a `Call` adds nothing |
| `StopTimeout` | 5 seconds | cut off when the server stops |

A call that waits holds one goroutine of gRPC, its request, and a place in a map. When its caller leaves, all of that is freed. In a test with 500 calls that wait for one job, each call took one goroutine at the server and one at the caller, and 7 to 8 kB of heap for both sides together, with the race detector on.

With a store that can wait for a job to end, as both stores of this library can, a call asks the store nothing while it waits: the store in memory is told when a job ends, and the one for Redis asks for all jobs that are waited for in one go, once a second. With any other store each call reads its job once a second.

Other settings of gRPC, like keepalive or a limit for the streams of one connection, go in `Options`.

## Statuses

Every status that the service makes has one detail, an `ErrorDetail` of the definition. Its `reason` says what happened, so that no caller has to read the text.

| What happened | Code | `reason` | What else the detail has | What to do |
| --- | --- | --- | --- | --- |
| A job of the request cannot be added | `INVALID_ARGUMENT` | `INVALID_JOB` | `field`, such as `job.options.timeout` or `jobs[2].name` | Change the request. Nothing was added. |
| The store has a job with this id | `ALREADY_EXISTS` | `JOB_EXISTS` | `job_ids` | After a retry: the first try worked. |
| No such job, or it is in a queue of others | `NOT_FOUND` | `JOB_NOT_FOUND` | `job_ids` | |
| The job ended without success | `FAILED_PRECONDITION` | `JOB_FAILED` | `job_status`, and `job_error` with the message and the code that are stored | Calling again makes another job. |
| The store holds another version of the storage format | `FAILED_PRECONDITION` | `FORMAT_MISMATCH` | `job_ids` | Use a server of the right version. |
| The caller stopped waiting | `DEADLINE_EXCEEDED`, `CANCELLED` | `WAIT_ENDED` | `job_ids` | `AwaitJob`. Most callers get this status from their own library, without a detail. |
| The store cannot be reached, or is closed | `UNAVAILABLE` | `STORE_UNAVAILABLE` | `job_ids` | Try again, with the same id. |
| The server stops | `UNAVAILABLE` | `SERVER_STOPPING` | `job_ids`, if the job is stored | `AwaitJob` at another server, or the same call again if there is no id. |
| The server does not know the caller | `UNAUTHENTICATED` | `NOT_SIGNED_IN` | | |
| The caller may not add jobs, or not to this queue | `PERMISSION_DENIED` | `NOT_ALLOWED` | | Nothing was added. |
| More jobs than one call may have | `RESOURCE_EXHAUSTED` | `BATCH_TOO_LARGE` | | Send fewer at once. |
| No more calls may wait | `RESOURCE_EXHAUSTED` | `TOO_MANY_WAITING` | | Try again later. Nothing was added. |

Each reason is written `ERROR_REASON_` and the name above. A status that gRPC makes has no detail: for a request that is too large, for a deadline that ends at the caller, for a connection that is lost.

Which job is refused, and for what, is decided by the checks of the library, the same that a Go program meets. The server does not round a value to one that is allowed.

`job_ids` are the ids of the jobs that the store was asked about, so they are there when it is open whether a job was added. A status has to be small, since some gRPC libraries take no more than 8 KiB of it. So ids of more than 2048 bytes together are left out, as is the id in the header of `Call`, and of the message of a job's error only the first 1024 bytes are sent. `GetJob` returns all of it.

What the store says about itself is not sent to callers. They get `UNAVAILABLE` with a fixed text, and the error goes to `OnError` of the `Config`.

## Stopping

When the context of `Run` is over:

1. The server takes no more connections, and the health service says `NOT_SERVING`.
2. Calls that wait for a job end with `UNAVAILABLE` and `ERROR_REASON_SERVER_STOPPING`, with the id of the job. The caller goes on with `AwaitJob` at another server of the same store.
3. All other calls run to their end, for up to `StopTimeout`. Those that still run then are cut off, and `Run` returns an error.

No job is lost or changed by a stop. A job that a `Call` has added stays where it is, and its worker goes on.

## Health and reflection

The server has the health service of gRPC. It says `SERVING` for `""` and for `exyron.queue.v1.ClientService` while the server runs. **It does not say whether the store can be reached**: the stores have no call that only asks that, so this is missing.

Reflection is off. `Reflection` in the `Config` turns it on, for tools like grpcurl. Both need the sign-in.

## The generated code

The package `queuev1` is generated from the definition and committed. Do not change it by hand. A job of CI generates it again with fixed versions of the tools and fails if the result differs. It then keeps the right files as the artifact `generated-code`. The same job lints the definition, and compares it with the one on the main branch once there is one, so that a change that breaks callers is noticed.

To generate it yourself, install buf and the two generators in the versions that `.github/workflows/ci.yml` names, and run `buf generate` in this directory.

## Dependencies

| Module | For | License |
| --- | --- | --- |
| `google.golang.org/grpc` | the server | Apache-2.0 |
| `google.golang.org/protobuf` | the messages | BSD-3-Clause |

The rest comes with these two: `golang.org/x/net`, `golang.org/x/sys` and `golang.org/x/text` (BSD-3-Clause), and `google.golang.org/genproto/googleapis/rpc` (Apache-2.0). The three of golang.org/x are newer than the ones gRPC asks for: `golang.org/x/net` before v0.64.0 has two known faults, GO-2026-7051 and GO-2026-7052, in packages that gRPC imports.
