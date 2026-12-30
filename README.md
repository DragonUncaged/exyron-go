# exyron-go

A job queue for Go. One part of a program adds jobs, another part runs them, and a job that fails gets another run.

```go
package main

import (
	"context"
	"fmt"
	"log"

	exyron "github.com/DragonUncaged/exyron-go"
	"github.com/DragonUncaged/exyron-go/memstore"
)

type Mail struct {
	To string `json:"to"`
}

// SendMail is known to the part that adds jobs and to the part that runs them.
var SendMail = exyron.NewTask[Mail, exyron.None]("mail.send", exyron.MaxAttempts(5))

func main() {
	ctx, stop := context.WithCancel(context.Background())
	store := memstore.New()

	client, err := exyron.NewClient(store, exyron.ClientConfig{})
	if err != nil {
		log.Fatal(err)
	}
	if _, err := SendMail.Enqueue(ctx, client, Mail{To: "ada@example.com"}); err != nil {
		log.Fatal(err)
	}

	worker, err := exyron.NewWorker(store, exyron.WorkerConfig{
		Queues: map[string]int{SendMail.Queue(): 20}, // at most 20 jobs at once
	})
	if err != nil {
		log.Fatal(err)
	}
	err = exyron.Handle(worker, SendMail, exyron.NoResult(func(ctx context.Context, mail Mail) error {
		fmt.Println("mail to", mail.To)
		stop() // A real program goes on until it is asked to stop.
		return nil
	}))
	if err != nil {
		log.Fatal(err)
	}
	if err := worker.Run(ctx); err != nil {
		log.Fatal(err)
	}
}
```

## Installing

You need Go 1.26 or later. The library, the store for Redis and the gRPC server are three modules, so that a program gets only the drivers that it uses:

```sh
go get github.com/DragonUncaged/exyron-go@latest            # the library, with a store in memory
go get github.com/DragonUncaged/exyron-go/redisstore@latest # the store for Redis
go get github.com/DragonUncaged/exyron-go/rpc@latest        # the gRPC server
```

**All the modules that you use belong at the same version.** They are released together, and `redisstore` uses internal packages of the library, so it may not compile with another version of it. `rpc` uses only what every program can use, but that can change too while the version starts with v0. To raise them, name them all in one command:

```sh
go get github.com/DragonUncaged/exyron-go@latest github.com/DragonUncaged/exyron-go/redisstore@latest github.com/DragonUncaged/exyron-go/rpc@latest
```

Leave out a module that you do not use.

## What does not exist yet

v0.1.0 is the first release: the library, the store for Redis and the gRPC server. A version that starts with v0 makes no promise to stay as it is, so the next one can change how the library is used. On Redis it shares queues with the Node version of Exyron, so a job added from one can be run by the other. Still missing:

- **A store for PostgreSQL or SQLite.** There is one for Redis, and one that keeps its jobs in memory, for tests.
- **Workers in other languages.** A program in any language can add jobs, wait for their results and run jobs over gRPC, see [Other languages](#other-languages). A worker asks for its jobs with single calls: the stream on which they arrive by themselves is missing, and so is a test with a worker that is not written in Go.
- Tools for the dead letters, and repeated jobs.

## Adding jobs

A task binds the name of a job to the types of its input and result. Options such as `Queue`, `Priority`, `Delay`, `At`, `MaxAttempts` and `Timeout` can be given for the task and for a single job, where the job wins:

```go
job, err := SendMail.Enqueue(ctx, client, Mail{To: "ada@example.com"}, exyron.Delay(time.Hour))
```

To add several jobs in one call, make each with `NewJob` and pass them all to `client.Enqueue`. They can be of different tasks.

**After an error, add the same job again, not a new one.** When a connection breaks, nobody can tell whether the store took the job. `Enqueue` returns the job with the error for this case:

```go
if err != nil && job != nil {
	err = client.Enqueue(ctx, job) // exyron.ErrJobExists means that the first try worked
}
```

A second call of `SendMail.Enqueue` would make another job, and both could run. The documentation of `Client.Enqueue` says what each error means.

## Waiting for the result

`Call` adds a job, waits until a worker has run it, and returns what the handler returned. The worker can be in another program, and be one of the Node version:

```go
var ResizeImage = exyron.NewTask[Resize, Resized]("image.resize")

ctx, cancel := context.WithTimeout(ctx, 30*time.Second) // for the wait
defer cancel()
small, err := ResizeImage.Call(ctx, client, Resize{URL: "cat.png", Width: 200})
```

What it promises, and what not:

- **It waits for the end, not for the first run.** A job that fails gets its other runs as always. If it is given up, the error holds an `*exyron.JobError` with the message that was stored.
- **`ctx` limits the wait, not the job.** When `ctx` ends, the job stays in its queue or goes on running. The error is an `*exyron.CallError` with the job, and `ResizeImage.Await(ctx, client, id)` waits for it again, also from another program or after a restart.
- **It never adds a second job.** If a connection breaks while the job is added, the `CallError` says so with `Added` false. Pass its `Job` to `client.Enqueue`, as above, and then use `Await`.
- **Give it a `ctx` that ends.** While the store cannot be reached, it goes on trying.
- **A handler cannot call a job of the queue it works for.** It would keep a slot that the other job may need, and if all slots wait, nothing goes on. `Call` returns an error then. If you know that a slot stays free, use `Enqueue` and `Await`.

`client.Await(ctx, id)` waits for a job of any task and returns the job itself, with its status, its result and its error. Use it where the task is not known, or to see more than the result.

## Running jobs

The handler of a task is an ordinary function, `func(ctx context.Context, in In) (Out, error)`, that a test can call without a queue. Three things to know before writing one:

- **A job can run more than once**, for example after a crash or when the store cannot be reached for a minute. Do the work in a way that can be repeated. `exyron.JobFromContext(ctx)` gives the job, whose ID is the same in each run.
- **Pass `ctx` on.** It ends when the job has run for too long or the worker has to stop. A handler that ignores it goes on in the background, and what it returns is ignored.
- **The error decides what follows.** Any error gives the job another run after a delay, until `MaxAttempts` is reached. `exyron.Permanent(err)` gives it up at once, and `exyron.RetryAfter(d, err)` names the delay. A payload that does not fit `In` is given up without calling the function.

If the input has a `Validate() error` method, it is called when a job is made and again before it runs.

A worker stops when the context of `Run` ends. Running jobs then have 25 seconds to finish, unless `ShutdownTimeout` says otherwise.

## Middleware

`WorkerConfig.Middleware` goes around the handler of each job, in the way that is known from `net/http`: code after `next` sees the result or the error. `ClientConfig.Middleware` goes around adding jobs, once for each call. `ExampleMiddleware` and `ExampleEnqueueMiddleware` show one of each.

## Stores

`exyron.Storage` says what a store has to do. `memstore` is a store in the memory of one program, for tests: its jobs run only in the program that adds them, and are gone when it ends.

`redisstore` keeps jobs in Redis 6.0.6 or later, but not in a Redis Cluster. Every program that uses the same Redis and the same key prefix shares the queues, whether it uses the Go or the Node version. A test runs both on one queue, on the oldest and the newest Redis: each adds jobs for the other, does the next run of a job that failed in the other, follows a pause that the other set, finishes the jobs of the other after it was killed, leaves the other a job that runs for longer than a minute, and waits for the result of a job that the other runs. It is a module of its own, so that only programs that use it need a Redis driver.

```go
store, err := redisstore.Open(ctx, "redis://localhost:6379", redisstore.KeyPrefix("shop"))
if err != nil {
	log.Fatal(err)
}
defer store.Close()
```

A worker with nothing to do waits at Redis for the next job, on a second connection that all its queues share. The first queue that waits sees a new job at once, and the others within about a second.

While a program waits for results, the store has one more connection, on which Redis tells it that a job has ended. As such a message can get lost, the store also asks for the status of all jobs that are waited for, once a second and with all of them in one go. So a call sees the end of its job at once, or else about a second later. It costs two reads of the job, and a short question for each second it waits. All of this ends a second or two after the last call.

You can use `storagetest` to check the storage contract. A store with a server needs its own tests for format version mismatches and calls that fail partway through because the connection is lost.

```go
func TestStore(t *testing.T) {
	storagetest.Run(t, func(t *testing.T) exyron.Storage { return open(t) })
}
```

## Other languages

The module `rpc` is a gRPC server on top of a client and a store of this library. Through it a program in any language adds one job or several, calls a job and waits for its result, waits for a job that was added before, and reads a job. It can also run jobs: a worker fetches jobs of a queue, renews its claims on them while they run, and says for each run whether it succeeded, failed or is given back. The definition of the two services is [rpc/proto/exyron/queue/v1/queue.proto](rpc/proto/exyron/queue/v1/queue.proto), from which the tools of each language generate a client.

```go
server, err := rpc.NewServer(client, rpc.Config{
	Authenticate: rpc.Tokens(map[string]rpc.Identity{
		os.Getenv("SHOP_TOKEN"):   {Name: "shop", Queues: []string{"mail"}, CanEnqueue: true},
		os.Getenv("MAILER_TOKEN"): {Name: "mailer", Queues: []string{"mail"}, CanWork: true},
	}),
	TLS:         tlsConfig,
	WorkerStore: store, // the store of the client; only if workers run jobs through this server
})
if err != nil {
	log.Fatal(err)
}
log.Fatal(server.ListenAndRun(ctx, ":50051"))
```

- **It does not run without sign-in.** A function of yours says who a caller is, which queues it may use, whether it may add jobs and whether it may run jobs. `rpc.Tokens` does that for callers with a token each. A caller that reads or awaits a job in a queue that it may not use is told that there is no such job.
- **A worker follows the rules of the library without having a copy of them.** It reports a failure, and the server decides about another run, the backoff and the dead letters as a Go worker does. The server also moves the jobs that are due and puts back the jobs of workers that are gone, which such a worker cannot do.
- **Without TLS it runs only on a loopback address or a Unix socket**, unless you say that something in front of it does the encryption.
- **It limits** the size of a request, the jobs of one batch, the claims of one renewal, the calls that wait at the same time, with a limit of their own for the workers that wait for jobs, and the queues whose jobs it puts back for workers.
- **A status says what happened in a form for programs**, not only as text: which field of a job was refused, that an id is taken, the stored error of a job that failed.
- **When it stops, calls that wait are told to ask another server**, and no job is lost. The claims that workers hold stay as they are, and another server of the same store takes them.

[rpc/README.md](rpc/README.md) has the loop of a worker and what it has to expect, the table of statuses, and the rules for sign-in and TLS. It is a module of its own, so that only programs that use it need gRPC. Still missing: the stream on which a worker gets its jobs as they arrive, a server that ends a run after its timeout, events and middleware for the runs of these workers, and a test with a caller or a worker in another language.

## Speed and memory

On a machine with 4 cores as Linux counts them, of which Redis had one and the workers two, a worker needed 10.2 MB while it waited for jobs and at most 16.3 MB with 100 at once, where the Node version needed 80.7 and 266 MB. With a handler that does nothing it did 6,260 jobs a second against 6,489 of Node with 1 at once, 27,367 against 24,825 with 10, and 32,619 against 30,817 with 100. So it met the target of being level with Node with 10 and with 100 at once, and missed it with 1, by 4% here and by 8% on another machine. With a handler that hashes 1 MB it did 10% more jobs than two Node processes on the same two cores. Until now the workers could use the thread beside Redis on the same core of the processor in this measurement, which slowed Redis down more for the Go version than for Node: measured both ways in one run, the Go version did 0.98, 0.78 and 1.04 of Node's jobs with 1, 10 and 100 at once that way, and 0.95, 1.09 and 1.03 with that thread idle. [bench](bench/README.md) has all numbers and targets, and says how they were measured and why that changed.

## Build and test

You need Go 1.26 or later. An older Go fetches the right version by itself, unless `GOTOOLCHAIN` is set to `local`.

```sh
go build ./...
go test -race ./...
golangci-lint run
```

The tests of the main module need no database. One of them runs the program at the top of this file. Two of them can also run as fuzz tests, `FuzzDecode` and `FuzzRoundTrip` in `internal/format`, and CI does so for 30 seconds. Two tests do random things for a moment, or for as long as `EXYRON_RANDOM_RUN` says: `TestRandomUse` in `memstore` lets many goroutines use one store, and `TestRandomTrouble` runs workers on a store that fails. For example: `EXYRON_RANDOM_RUN=1m go test -race -run RandomTrouble .` The lint rules are in `.golangci.yml`, and the version of golangci-lint is in `.github/workflows/ci.yml`.

The tests of `redisstore` are skipped unless `EXYRON_REDIS_URL` names a Redis that they may write to. They refuse port 6379, where a Redis with real data is likely to be, and they remove what they have written.

```sh
EXYRON_REDIS_URL=redis://localhost:6390 go -C redisstore test -race ./...
```

The tests of `rpc` need no database either. They run a server, its callers and its workers in one process: `go -C rpc test -race ./...`

The calls of workers are tested on Redis too, in `internal/rpcredis`: a server on a store of `redisstore`, and workers that reach only the server. It is a module of its own, so that the module of the server does not require the Redis client. Its tests are skipped without `EXYRON_REDIS_URL`, like those of `redisstore`.

```sh
EXYRON_REDIS_URL=redis://localhost:6390 go -C internal/rpcredis test -race ./...
```

The test of Go and Node on one queue is in `internal/interop` and takes about two minutes, because a job of a killed program is free only after one, and another job has to run for longer than that. It needs `node`, and in `EXYRON_NODE_PROJECT` the absolute path of a checkout of the [Node project](https://github.com/DragonUncaged/exyron) in which the packages `core` and `backend-redis` are built. Without that variable it is skipped. The workflow has the commit that it runs with.

```sh
EXYRON_NODE_PROJECT=<path to the Node project> EXYRON_REDIS_URL=redis://localhost:6390 go -C internal/interop test -race ./...
```

`.github/install/check.sh` installs the three modules in a new module outside the checkout, as a program that uses them does, and runs programs with them. CI runs it for each change with the modules of that change, and again with the published ones after a release.

## The storage format

`spec/` holds the format in which jobs are stored, and is what lets the two versions share a queue. `spec/FORMAT.md` describes it. The Redis scripts, the SQL schemas and the test data beside it are part of it.

These files are a copy. They are edited only in the Node project. `spec/MANIFEST` lists the commit they come from and a SHA-256 for each file, and a test fails when a file does not match it. The Go files in `spec/` belong to this project and are not in the manifest.

To renew the copy, check out the wanted commit of the Node project and run this from the root of this repository:

```sh
go run ./internal/specsync <path to the Node project>
```

It refuses to run while that project has uncommitted changes under `spec/`. If the version of the format changed, a test fails until `Major` and `Minor` in `spec/spec.go` are changed too.

## License

MIT, with two notices:

- `LICENSE` covers the Go code and everything else that is not named below.
- `spec/LICENSE` is the licence of the Node project. It covers the files that are listed in `spec/MANIFEST`.
