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

## What does not exist yet

This is early work and nothing is released. On Redis it shares queues with the Node version of Exyron, so a job added from one can be run by the other. Still missing:

- **A store for PostgreSQL or SQLite.** There is one for Redis, and one that keeps its jobs in memory, for tests.
- **Adding a job and waiting for its result.** Until then, `client.Job` reads a job with its status and result.
- Tools for the dead letters, repeated jobs, and gRPC.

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

`redisstore` keeps jobs in Redis 6.0.6 or later, but not in a Redis Cluster. Every program that uses the same Redis and the same key prefix shares the queues, whether it uses the Go or the Node version. A test runs both on one queue, on the oldest and the newest Redis: each adds jobs for the other, does the next run of a job that failed in the other, follows a pause that the other set, finishes the jobs of the other after it was killed, and leaves the other a job that runs for longer than a minute. It is a module of its own, so that only programs that use it need a Redis driver.

```go
store, err := redisstore.Open(ctx, "redis://localhost:6379", redisstore.KeyPrefix("shop"))
if err != nil {
	log.Fatal(err)
}
defer store.Close()
```

A worker with nothing to do waits at Redis for the next job, on a second connection that all its queues share. The first queue that waits sees a new job at once, and the others within about a second.

You can use `storagetest` to check the storage contract. A store with a server needs its own tests for format version mismatches and calls that fail partway through because the connection is lost.

```go
func TestStore(t *testing.T) {
	storagetest.Run(t, func(t *testing.T) exyron.Storage { return open(t) })
}
```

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

The test of Go and Node on one queue is in `internal/interop` and takes about two minutes, because a job of a killed program is free only after one, and another job has to run for longer than that. It needs `node`, and in `EXYRON_NODE_PROJECT` the absolute path of a checkout of the [Node project](https://github.com/DragonUncaged/exyron) in which the packages `core` and `backend-redis` are built. Without that variable it is skipped. The workflow has the commit that it runs with.

```sh
EXYRON_NODE_PROJECT=<path to the Node project> EXYRON_REDIS_URL=redis://localhost:6390 go -C internal/interop test -race ./...
```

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
