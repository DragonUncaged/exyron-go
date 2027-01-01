# exyron-go

Exyron is a job queue for Go. A program adds typed jobs to Redis, and other programs run them and try again when one fails. It shares its queues with the [Node version](https://github.com/DragonUncaged/exyron), and programs in other languages use them through a gRPC server.

[Guides and examples](#documentation) | [API documentation](https://pkg.go.dev/github.com/DragonUncaged/exyron-go)

## Features

- The input and the result of a job are Go types, and a handler is an ordinary function.
- Jobs wait in Redis 6.0.6 or later. A store in memory is there for tests.
- A job that fails runs again after a growing delay. After its last run it goes to the dead letters.
- Jobs can have a delay, a start time, a priority and a time limit.
- `Call` adds a job and waits for its result.
- When a program crashes, another worker gets its jobs within about a minute and a half.
- You can pause a queue, wrap handlers in middleware and listen to events.
- Programs in other languages add jobs and run them over gRPC.
- The main module depends on nothing but the standard library.

## Installing

You need Go 1.26 or later.

```sh
go get github.com/DragonUncaged/exyron-go@latest \
  github.com/DragonUncaged/exyron-go/redisstore@latest \
  github.com/DragonUncaged/exyron-go/rpc@latest
```

These are three modules: the library, the store for Redis and the gRPC server. Leave out what you do not use.

**Keep them at the same version.** `redisstore` uses internal packages of the library and may not compile with another version of it. Run the same command to upgrade.

## A first program

This one needs no server, because it keeps its jobs in memory:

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

// SendMail is the task. The side that adds jobs and the side that runs them both use it.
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

To use Redis, import `redisstore` in place of `memstore` and open the store like this:

```go
store, err := redisstore.Open(ctx, "redis://localhost:6379", redisstore.KeyPrefix("shop"))
if err != nil {
	log.Fatal(err)
}
defer store.Close()
```

Now the client and the worker can be two programs. Both need the same Redis, the same prefix and the task `SendMail`. [examples/mail](examples/mail) has them ready to run.

## What you do next

**Set options**, for a task or for a single job:

```go
job, err := SendMail.Enqueue(ctx, client, mail, exyron.Delay(time.Hour), exyron.Priority(5))
```

[All options](docs/jobs.md#options)

**Wait for a result.** The worker can be in another program:

```go
small, err := ResizeImage.Call(ctx, client, Resize{URL: "cat.png", Width: 200})
```

[More about results](docs/jobs.md#waiting-for-the-result)

**Decide what an error does.** Any error gives the job another run, until `MaxAttempts` is reached. A handler can also choose:

```go
return exyron.Permanent(err)                  // give the job up now
return exyron.RetryAfter(10*time.Minute, err) // run it again in 10 minutes
```

[More about errors](docs/jobs.md#errors)

**A job can run more than once**, even if no run fails. That happens when a program crashes, or cannot reach Redis for a minute. Write handlers so that a second run does no harm. The ID of the job is the same in each run. [How to write a handler](docs/jobs.md#writing-a-handler)

## Speed and memory

| | Go | Node |
|---|---|---|
| Memory while waiting for jobs | 10.2 MB | 80.7 MB |
| Highest memory, 100 empty jobs at once | 16.3 MB | 265.7 MB |
| Empty jobs a second, 1 at once | 6,260 | 6,489 |
| Empty jobs a second, 10 at once | 27,367 | 24,825 |
| Empty jobs a second, 100 at once | 32,619 | 30,817 |
| Jobs a second that hash 1 MB, 10 at once | 2,604 | 2,370 with two processes |

Node is faster with 1 job at once. Both versions ran on a GitHub machine with 4 cores as Linux counts them, of which Redis had one and the workers two. Empty jobs mostly measure Redis. [bench](bench/README.md) has all numbers and the method.

## What is missing

- A store for PostgreSQL or SQLite, and support for Redis Cluster.
- Repeated jobs, and tools for the dead letters.
- A gRPC stream that sends jobs to workers. They have to ask for them.
- A test of the gRPC server with a language other than Go.
- A stable API. While the version starts with v0, the next one can change how you use the library.

## Documentation

- [Jobs](docs/jobs.md): adding them, waiting for results, handlers, errors, middleware
- [Stores](docs/stores.md): Redis, memory, sharing with Node, writing your own
- [gRPC server](rpc/README.md): callers and workers in other languages, sign-in, TLS
- [API documentation](https://pkg.go.dev/github.com/DragonUncaged/exyron-go)
- Examples: [two programs on Redis](examples/mail), [a call with a result](examples/call), [a gRPC server](examples/grpcserver)
- [Contributing](CONTRIBUTING.md): building, tests, renewing the storage format

## License

MIT, with two notices. [LICENSE](LICENSE) covers the Go code and everything else that is not named here. [spec/LICENSE](spec/LICENSE) is the licence of the Node project and covers the files that [spec/MANIFEST](spec/MANIFEST) lists.
