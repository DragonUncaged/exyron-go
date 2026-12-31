# rpc

A gRPC server through which a program in any language uses a queue. It adds jobs, calls a job and waits for its result, waits for a job that exists, and reads a job. **It can also run jobs:** a worker fetches jobs, renews its claims on them, and says what happened in each run. Such a worker needs only the server: no client for Redis, no script, and no knowledge of how jobs are stored.

The first part stands on an `exyron.Client` and the second on the store itself, so both work with every store.

**Not there yet:** a stream on which a worker gets its jobs as they arrive (a worker asks with single calls), and a test with a caller or a worker that is not written in Go. [What is missing for workers](#what-is-missing-for-workers) has the rest.

It is a module of its own, so that only programs that use it need gRPC. [Installing](../README.md#installing) says how to get it, and why it belongs at the same version as the library.

## Starting a server

```go
client, err := exyron.NewClient(store, exyron.ClientConfig{})
if err != nil {
	log.Fatal(err)
}
server, err := rpc.NewServer(client, rpc.Config{
	Authenticate: rpc.Tokens(map[string]rpc.Identity{
		os.Getenv("SHOP_TOKEN"):   {Name: "shop", Queues: []string{"mail"}, CanEnqueue: true},
		os.Getenv("MAILER_TOKEN"): {Name: "mailer", Queues: []string{"mail"}, CanWork: true},
	}),
	TLS:         tlsConfig,
	WorkerStore: store, // only if workers run jobs through this server
})
if err != nil {
	log.Fatal(err)
}
log.Fatal(server.ListenAndRun(ctx, ":50051"))
```

`Run` and `ListenAndRun` serve until `ctx` is over, and then stop in order, see below. `Example` in `example_test.go` is a whole program with a worker and a caller, and `Example_worker` one whose worker reaches only the server.

`WorkerStore` turns on the service for workers. **It has to be the store that the client was made with.** The server cannot check that, because a client does not show its store. With another one, callers add their jobs to one store and workers fetch from the other: no worker of this server runs a job that was added through it, a `Call` waits for a result that does not come, and `GetJob` does not find the jobs that the workers run. A server without `WorkerStore` answers every call of a worker with `UNIMPLEMENTED` and `ERROR_REASON_WORKERS_NOT_SERVED`.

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

## Running jobs from another language

The same definition has a second service, `WorkerService`, for a program that runs jobs. It is served if the server has a `WorkerStore`. A worker signs in like every caller, so with `rpc.Tokens` its token goes in the metadata `authorization`. It needs `CanWork` and the queue, see [Sign-in](#sign-in).

| Method | What it does |
| --- | --- |
| `FetchJobs` | Hands out up to `max_jobs` jobs of one queue, and waits for up to `wait` if none is ready. |
| `RenewJobs` | Confirms the claims that the worker still has, and returns the ids of the jobs whose claims are lost. |
| `FinishJob` | Says what happened in one run: it succeeded, it failed, or the job is given back. |

The loop of a worker:

1. **Fetch.** Call `FetchJobs` with the queue, the number of jobs that the worker has room for, and a time to wait, such as 20 seconds. An empty response means that no job came in that time: call again. Each job comes as an `Assignment`, which has the job, a `claim`, and two times.
2. **Run** each job. `job.name` says which handler it is for, `job.payload_json` is its input, and `job.attempt` counts its runs. Keep `job.timeout` yourself: when a run takes longer, stop it and report a failure with the message `[JOB_TIMEOUT] Handler timeout`, which is what the workers of the Go and of the Node library store.
3. **Renew** while jobs run. Every `renew_every`, which is 20 seconds, call `RenewJobs` with all claims that you hold, in one call. A claim that is not renewed for `lost_after`, which is 60 seconds, is lost within 30 seconds more, and its job is handed out again.
4. **Finish.** Call `FinishJob` once for each run, with the claim and exactly one of three: `success` with the result as JSON, `failure` with a message, or `release` to give the job back without an outcome, as a worker does that shuts down. Set `started` in a release if the handler had begun.

**What becomes of a job after a failure is decided by the server**, with the rules of a worker of the Go library, so a worker in any language follows them without having a copy:

- The job runs again after its backoff while `attempt` is below `max_attempts`, and goes to the dead letters after its last run.
- `permanent` sends it to the dead letters at once.
- `retry_after` asks for another run after that time, whatever `max_attempts` says.

The response says what the job became, in `job_status`, and after what time it runs again, in `retry_delay`.

What a worker has to expect:

- **A job can run twice.** It is handed out again when its claim was lost while the run went on, and when the response that carried it never arrived. So a handler has to be safe to run again, as with every worker of this library.
- **A claim can be lost**: it was not renewed in time, or the store was emptied. `RenewJobs` then returns the id of the job in `lost_job_ids`, and `FinishJob` answers with `OUTCOME_STATE_CLAIM_LOST`. That is an answer and not an error status, because it is an ordinary event, and because sending the call again cannot help. Stop the run if you can, and report nothing: another worker has the job, or it has ended.
- **An answer can be lost.**
  - Of `FetchJobs`: the jobs in it stay claimed and nobody renews them, so they are handed out again after a minute to a minute and a half, with no run counted. If the server sees that the caller has left, it gives them back at once.
  - Of `RenewJobs`: call again. Renewing twice does no harm.
  - Of `FinishJob`: call again with the same claim. If the first call was stored, the second one answers `OUTCOME_STATE_CLAIM_LOST`, which then means that it worked. A worker that has to know reads the job with `GetJob`: after a success it is completed and has the result, and after a failure its `attempt` is higher or it is dead.
- **`UNAVAILABLE` means try again**, after a pause, at another server if there is one. The store holds the claims and the server does not, so any server of the same store renews and finishes them.
- **A handler should not call a job of the queue it works for** and wait for it, with `Call` or `AwaitJob`. It keeps its place among the jobs that the worker runs at once, and if all of them wait, nothing goes on. The server cannot refuse such a call, because it does not see whether its caller is a handler.

### What the server does for workers

A worker of the library keeps its queues moving. A worker that only makes calls cannot, so the server does it while it runs:

- **It moves the jobs whose time has come to their queues**, once a second or sooner: jobs that were added for later, and jobs that wait for another run. That is one call for all queues of the store.
- **It puts back the jobs whose claims nobody renewed**, every 30 seconds, for each queue that workers call it for. It learns of a queue from their calls: a `FetchJobs` for it, or a claim on one of its jobs in `RenewJobs` or `FinishJob`. Five minutes after the last such call it stops, and the first `FetchJobs` that comes later puts the jobs back at once.

**It looks after a limited number of queues**, `MaxWorkerQueues`, which is 1000 unless the `Config` says otherwise. Each queue costs the store one call every 30 seconds, and a caller that may run the jobs of every queue can name as many queues as it likes. At the limit:

- A `FetchJobs` for one more queue is refused with `RESOURCE_EXHAUSTED` and `ERROR_REASON_TOO_MANY_QUEUES`, before it claims anything. It would hand out jobs that the server does not put back when their worker is gone.
- A queue that the server looks after already goes on as before.
- `RenewJobs` and `FinishJob` are never refused for this: the job exists, and its worker has to be able to keep it and to end it. A claim on a job of one more queue is renewed and ended as always. The server just does not begin to look after that queue. If the worker of such a job goes away, the job is put back by another program that works for the queue, or by this server once it has room and a worker fetches from the queue.
- There is room again when the server lets go of a queue, five minutes after the last call for it. That can take up to half a minute longer, until the server next puts jobs back.

Why from the calls: a store cannot list its queues, and the server cannot know which queues other programs look after. A queue that only Go or Node workers work for is looked after by those.

### What is missing for workers

- **The stream.** A worker asks for jobs with single calls. A stream on which jobs arrive as soon as they are ready, with the number that the worker has room for and a way to drain it, is not in the definition yet.
- **The server does not end a run.** A worker that does not keep `job.timeout` and goes on renewing keeps its job. The server cannot tell a worker to stop a run either.
- **No events.** `OnEvent` of a Go worker is not called for runs of these workers. The response of `FinishJob` says what became of the job.
- **No middleware.** The `Middleware` of a `WorkerConfig` wraps handlers in a Go program, and the server has none around a run that happens elsewhere.
- **A test with a worker in another language.** The tests use the Go client that is generated from the definition.

## Sign-in

A server does not run without an `Authenticator`, and this package has none that lets everyone in. It is asked about every call, with the context and the full name of the method, and answers with an `Identity`:

```go
type Identity struct {
	Name       string   // for logs and middleware
	Queues     []string // the queues that the caller may use
	AllQueues  bool     // every queue
	CanEnqueue bool     // whether it may add jobs
	CanWork    bool     // whether it may run jobs
}
```

The zero value may do nothing. The rules, which hold for every method and are tested for each one that the definition has:

- A caller that is not signed in gets `UNAUTHENTICATED`. That includes the health service, reflection, and methods that the server does not have, so that a stranger cannot find out what it serves.
- `Enqueue`, `EnqueueBatch` and `Call` need `CanEnqueue` and the queue of every job. Otherwise they return `PERMISSION_DENIED` and add nothing.
- `AwaitJob` and `GetJob` need the queue of the job. **A job in another queue looks exactly like a job that does not exist:** `NOT_FOUND`, with the same text and detail. If it were `PERMISSION_DENIED`, a caller could find out by reading which ids are taken, and so whether another program has a certain job.
- `FetchJobs`, `RenewJobs` and `FinishJob` need `CanWork` and the queue of every job and claim. Otherwise they return `PERMISSION_DENIED`, and nothing is claimed, renewed or stored. `CanWork` and `CanEnqueue` are separate: a caller that only adds jobs cannot take any, and a worker adds none.
- **A claim names its queue, and the server checks that against the stored job.** A claim that names another queue than the one its job is in counts as lost, and so does a claim with the token of another job, or for a job that does not exist. So a worker cannot renew or end a job of a queue that it may not use, and it cannot learn whether such a job exists. The server reads the job for this and does not leave it to the store. It needs the job anyway, to decide what becomes of it after a failure, and the store can be one that does not know such a claim. The two stores of this library do: `Confirm` and `Release` take a claim that names another queue than the one its job is in for a claim that the caller does not have.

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
| `MaxFetchJobs` | 100 | a `FetchJobs` that asks for more gets this many |
| `MaxFetchWait` | 30 seconds | a `FetchJobs` that asks for longer waits this long |
| `MaxWaitingFetches` | 1000 | `RESOURCE_EXHAUSTED`, `ERROR_REASON_TOO_MANY_WAITING`; nothing is claimed |
| `MaxRenewClaims` | 1000 | `RESOURCE_EXHAUSTED`, `ERROR_REASON_BATCH_TOO_LARGE`; nothing is renewed |
| `MaxWorkerQueues` | 1000 | a `FetchJobs` for one more queue gets `RESOURCE_EXHAUSTED`, `ERROR_REASON_TOO_MANY_QUEUES`; nothing is claimed. `RenewJobs` and `FinishJob` are not refused |

A call that waits holds one goroutine of gRPC, its request, and a place in a map. When its caller leaves, all of that is freed. In a test with 500 calls that wait for one job, each call took one goroutine at the server and one at the caller, and 7 to 8 kB of heap for both sides together, with the race detector on.

With a store that can wait for a job to end, as both stores of this library can, a call asks the store nothing while it waits: the store in memory is told when a job ends, and the one for Redis asks for all jobs that are waited for in one go, once a second. With any other store each call reads its job once a second.

**The calls of workers that wait for jobs have a limit of their own**, `MaxWaitingFetches`, apart from `MaxWaitingCalls`. If they shared one, the callers that wait for results could keep out the workers that make them. A `FetchJobs` that does not wait counts against neither.

A `FetchJobs` that waits holds one goroutine. With a store that can wait for jobs, as both stores of this library can, the wait is one call of the store. With the one for Redis it can end up to two seconds after its time. Any other store is asked again and again, after pauses that grow from a tenth of a second to a second. Keep `MaxFetchWait` below the time after which something between the workers and the server cuts off a call that says nothing.

All jobs of one `FetchJobs` come in one response, with their payloads. A caller takes no response that is larger than its own limit, which is 4 MiB in most libraries of gRPC, and the jobs of a response that it does not take stay claimed for a minute. So a worker with large payloads asks for few jobs at once.

`RenewJobs` reads the job of each claim, to check its queue, and then confirms all claims with one call. So a renewal costs the store one read for each claim and one call more. The store for Redis checks the queues again in that call, which is one more round trip for all claims together.

`MaxWorkerQueues` limits for how many queues the server puts back the jobs of workers that are gone, see [What the server does for workers](#what-the-server-does-for-workers).

Other settings of gRPC, like keepalive or a limit for the streams of one connection, go in `Options`.

## Statuses

Every status that the service makes has one detail, an `ErrorDetail` of the definition. Its `reason` says what happened, so that no caller has to read the text.

| What happened | Code | `reason` | What else the detail has | What to do |
| --- | --- | --- | --- | --- |
| A job of the request cannot be added | `INVALID_ARGUMENT` | `INVALID_JOB` | `field`, such as `job.options.timeout` or `jobs[2].name` | Change the request. Nothing was added. |
| A request of a worker cannot be used | `INVALID_ARGUMENT` | `INVALID_REQUEST` | `field`, such as `max_jobs` or `outcome.claim.token` | Change the request. Nothing was claimed, renewed or stored. |
| The store has a job with this id | `ALREADY_EXISTS` | `JOB_EXISTS` | `job_ids` | After a retry: the first try worked. |
| No such job, or it is in a queue of others | `NOT_FOUND` | `JOB_NOT_FOUND` | `job_ids` | |
| The job ended without success | `FAILED_PRECONDITION` | `JOB_FAILED` | `job_status`, and `job_error` with the message and the code that are stored | Calling again makes another job. |
| The store holds another version of the storage format | `FAILED_PRECONDITION` | `FORMAT_MISMATCH` | `job_ids` | Use a server of the right version. |
| The caller stopped waiting | `DEADLINE_EXCEEDED`, `CANCELLED` | `WAIT_ENDED` | `job_ids` | `AwaitJob`, or `FetchJobs` again. Most callers get this status from their own library, without a detail. |
| The store cannot be reached, or is closed | `UNAVAILABLE` | `STORE_UNAVAILABLE` | `job_ids` | Try again, with the same id or the same claim. |
| The server stops | `UNAVAILABLE` | `SERVER_STOPPING` | `job_ids`, if the job is stored | `AwaitJob` at another server, or the same call again if there is no id. A `FetchJobs` has claimed nothing. |
| The server does not know the caller | `UNAUTHENTICATED` | `NOT_SIGNED_IN` | | |
| The caller may not add jobs or may not run jobs, or not in this queue | `PERMISSION_DENIED` | `NOT_ALLOWED` | | Nothing was added, claimed, renewed or stored. |
| More jobs, or more claims, than one call may have | `RESOURCE_EXHAUSTED` | `BATCH_TOO_LARGE` | | Send fewer at once. |
| No more calls may wait | `RESOURCE_EXHAUSTED` | `TOO_MANY_WAITING` | | Try again later, or call `FetchJobs` without a time to wait. Nothing was added or claimed. |
| The server looks after as many queues for workers as it may, and `FetchJobs` names one more | `RESOURCE_EXHAUSTED` | `TOO_MANY_QUEUES` | | Ask another server of the same store, or try again later. Nothing was claimed. |
| The server is not set up for workers | `UNIMPLEMENTED` | `WORKERS_NOT_SERVED` | | Ask a server that has a `WorkerStore`. |

Each reason is written `ERROR_REASON_` and the name above. A status that gRPC makes has no detail: for a request that is too large, for a deadline that ends at the caller, for a connection that is lost.

**A claim that is lost is not in this table**, because it is not a status. `RenewJobs` and `FinishJob` answer it in their responses, see [Running jobs from another language](#running-jobs-from-another-language).

Which job is refused, and for what, is decided by the checks of the library, the same that a Go program meets. The server does not round a value to one that is allowed.

`job_ids` are the ids of the jobs that the store was asked about, so they are there when it is open whether a job was added. A status has to be small, since some gRPC libraries take no more than 8 KiB of it. So ids of more than 2048 bytes together are left out, as is the id in the header of `Call`, and of the message of a job's error only the first 1024 bytes are sent. `GetJob` returns all of it.

What the store says about itself is not sent to callers. They get `UNAVAILABLE` with a fixed text, and the error goes to `OnError` of the `Config`.

## Stopping

When the context of `Run` is over:

1. The server takes no more connections, and the health service says `NOT_SERVING`.
2. Calls that wait for a job end with `UNAVAILABLE` and `ERROR_REASON_SERVER_STOPPING`, with the id of the job. The caller goes on with `AwaitJob` at another server of the same store.
3. Calls of `FetchJobs` that wait end with the same status, and have claimed nothing. If the store hands out jobs to such a call just then, the worker gets them in a response, or they are given back to their queue if it has left.
4. The regular work for workers ends.
5. All other calls run to their end, for up to `StopTimeout`. Those that still run then are cut off, and `Run` returns an error.

No job is lost or changed by a stop. A job that a `Call` has added stays where it is, and its worker goes on.

**The claims that workers hold are not touched.** A worker renews and finishes them at another server of the same store. If there is none, they are lost after a minute like those of a worker that is gone, and their jobs run again. The store is still yours: close it after `Run` has returned, when the server does nothing with it any more.

## Health and reflection

The server has the health service of gRPC. It says `SERVING` for `""` and for `exyron.queue.v1.ClientService` while the server runs. For `exyron.queue.v1.WorkerService` it says `SERVING` only if the server has a `WorkerStore`, and `NOT_SERVING` otherwise. **It does not say whether the store can be reached**: the stores have no call that only asks that, so this is missing.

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
