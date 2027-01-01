# Jobs

- [Tasks](#tasks)
- [Adding jobs](#adding-jobs)
- [Options](#options)
- [Waiting for the result](#waiting-for-the-result)
- [Running jobs](#running-jobs)
- [Writing a handler](#writing-a-handler)
- [Errors](#errors)
- [Stopping a worker](#stopping-a-worker)
- [Middleware](#middleware)
- [Events](#events)
- [Pausing a queue](#pausing-a-queue)

## Tasks

A task binds the name of a job to the types of its input and its result. Put it in a package that both sides import, the one that adds jobs and the one that runs them:

```go
type Resize struct {
	URL   string `json:"url"`
	Width int    `json:"width"`
}

type Resized struct {
	URL string `json:"url"`
}

var ResizeImage = exyron.NewTask[Resize, Resized]("image.resize", exyron.Timeout(20*time.Second))
```

The store keeps both as JSON, as `encoding/json` writes them. Use `exyron.None` for a task without an input or without a result.

If the input has a `Validate() error` method, the library calls it when you make a job and again before the job runs.

## Adding jobs

```go
job, err := ResizeImage.Enqueue(ctx, client, Resize{URL: "cat.png", Width: 200}, exyron.Delay(time.Hour))
```

To add several jobs in one call, make each with `NewJob` and pass them all to `client.Enqueue`. They can be of different tasks.

**After an error, add the same job again, not a new one.** When a connection breaks, nobody can tell whether the store took the job. `Enqueue` returns the job with the error for this case:

```go
if err != nil && job != nil {
	err = client.Enqueue(ctx, job) // exyron.ErrJobExists means that the first try worked
}
```

A second call of `ResizeImage.Enqueue` would make another job, and both could run. The documentation of [`Client.Enqueue`](https://pkg.go.dev/github.com/DragonUncaged/exyron-go#Client.Enqueue) says what each error means.

## Options

You can give an option to the task, to a single job, or to both. The one of the job wins.

| Option | What it sets | Default |
|---|---|---|
| `Queue` | the queue in which the job waits | the name of the task |
| `Priority` | who goes first in a queue: the highest number | 0 |
| `Delay` | how long the job waits before its first run | 0 |
| `At` | the time of the first run, in place of a delay | not set |
| `MaxAttempts` | how many runs the job may have, the first included | 3 |
| `Timeout` | how long one run may take, 0 for no limit | 30 seconds |
| `BackoffKind` | how the delay between runs grows: fixed, linear or exponential | exponential |
| `BackoffBase` | the delay that the backoff starts from | 1 second |
| `BackoffCap` | the longest delay between two runs, before jitter | 5 minutes |
| `BackoffJitter` | whether each delay moves by up to 25% at random | true |
| `Defaults` | resets all options before it, those of the task included | |

## Waiting for the result

`Call` adds a job, waits until a worker has run it, and returns what the handler returned. The worker can be in another program, also in one of the Node version:

```go
ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
defer cancel()
small, err := ResizeImage.Call(ctx, client, Resize{URL: "cat.png", Width: 200})
```

- **It waits for the end, not for the first run.** A job that fails gets its other runs as always. If the job is given up, the error holds an `*exyron.JobError` with the stored message.
- **`ctx` limits the wait, not the job.** When `ctx` ends, the job stays in its queue or goes on running. The error is an `*exyron.CallError` that has the job. `ResizeImage.Await(ctx, client, id)` waits for it again, also from another program or after a restart.
- **Always give it a `ctx` that ends.** While the store cannot be reached, `Call` goes on trying.
- **It never adds a second job.** If the connection breaks while `Call` adds the job, `Added` is false in the `CallError`. Pass its `Job` to `client.Enqueue`, as above, and then use `Await`.
- **A handler cannot call a job of the queue it works for.** It would keep a slot that the other job may need, and if all slots wait, nothing goes on. `Call` returns an error then. If you know that a slot stays free, use `Enqueue` and `Await`.

`client.Await(ctx, id)` waits for a job of any task and returns the job itself, with its status, result and error. Use it when you do not know the task, or need more than the result.

[examples/call](../examples/call) is a whole program.

## Running jobs

```go
worker, err := exyron.NewWorker(store, exyron.WorkerConfig{
	Queues: map[string]int{ResizeImage.Queue(): 20}, // at most 20 jobs at once
})
if err != nil {
	return err
}
if err := exyron.Handle(worker, ResizeImage, resizeImage); err != nil {
	return err
}
return worker.Run(ctx)
```

A worker can have several queues, each with its own number of slots, so a full queue does not hold up another one.

If a worker gets a job for which it has no handler, the job goes to the dead letters. So programs that know different jobs need different queues.

## Writing a handler

A handler is an ordinary function that a test can call without a queue:

```go
func resizeImage(ctx context.Context, in Resize) (Resized, error)
```

For a function that returns only an error, pass `exyron.NoResult(f)` to `Handle`.

**A job can run more than once**, for example after a crash or when the worker cannot reach the store for a minute. Do the work in a way that you can repeat. `exyron.JobFromContext(ctx)` gives you the job, whose ID is the same in each run. Use the ID as a key with a payment or mail service, so that the service can drop the second request.

**Pass `ctx` on.** It ends when the job has run for too long, when the worker has lost the job, or when the worker has to stop. A handler that ignores it goes on in the background, and the worker ignores what it returns.

## Errors

| The handler returns | What follows |
|---|---|
| `nil` | The job is completed, and the store keeps the result. |
| any error | The job runs again after its backoff. After `MaxAttempts` runs it goes to the dead letters. |
| `exyron.Permanent(err)` | The job goes to the dead letters at once. |
| `exyron.RetryAfter(d, err)` | The job runs again after `d`. `MaxAttempts` does not limit this. |

A panic counts as an error, and so does a run that takes longer than its `Timeout`. A job whose payload does not fit the input type goes to the dead letters without a call of the handler.

## Stopping a worker

A worker stops when the context of `Run` ends. It takes no more jobs, and the running ones have 25 seconds to finish. `ShutdownTimeout` changes that. [examples/mail/worker](../examples/mail/worker/main.go) stops on Ctrl-C.

## Middleware

A middleware wraps the handler of every job. What `next` returns is the outcome of the run:

```go
func logged(next exyron.Handler) exyron.Handler {
	return func(ctx context.Context, job *exyron.Job) (json.RawMessage, error) {
		result, err := next(ctx, job)
		log.Println(job.Name, job.ID, err)
		return result, err
	}
}
```

Put it in `WorkerConfig.Middleware`. `ClientConfig.Middleware` does the same for adding jobs, once for each call. The API documentation has an example [for handlers](https://pkg.go.dev/github.com/DragonUncaged/exyron-go#Middleware) and one [for adding jobs](https://pkg.go.dev/github.com/DragonUncaged/exyron-go#EnqueueMiddleware).

## Events

`WorkerConfig.OnEvent` is a function that learns what the worker does, such as `JobCompleted`, `JobRetried`, `JobDead` or `StoreFailed`. Use it for logs and metrics, and return from it quickly. The [list of events](https://pkg.go.dev/github.com/DragonUncaged/exyron-go#Event) says when each one comes.

## Pausing a queue

`client.Pause(ctx, queue)` stops the jobs of a queue from starting, in every program that shares the store. A worker can take a second or so to notice. Running jobs go on, and you can still add jobs. The pause lasts until somebody calls `client.Resume`, also after a restart.
