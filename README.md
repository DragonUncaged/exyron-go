# exyron-go

Go version of the Exyron job queue. It is being built to share queues with the Node version, so that a job added from one can be run by the other.

Status: early work in progress. What exists is the job itself, with its stored form on Redis and the rules for retries, the interface of a store, a store in memory for tests, and the worker that runs jobs. There is no client yet, and no store for Redis, PostgreSQL or SQLite, so jobs can only run in the program that adds them, and nothing is released.

## Worker

A worker takes jobs from its queues, runs a handler for each and stores the outcome:

```go
worker, err := exyron.NewWorker(store, exyron.WorkerConfig{
	Queues: map[string]int{"mail": 20}, // at most 20 jobs at once
})
if err != nil {
	return err
}
err = worker.Handle("mail", func(ctx context.Context, job *exyron.Job) (json.RawMessage, error) {
	return nil, send(ctx, job.Payload)
})
if err != nil {
	return err
}
return worker.Run(ctx) // until ctx ends; then running jobs have 25 seconds to finish
```

Two things to know before writing a handler:

- **A job can run more than once**, for example after a crash or when the store cannot be reached for a minute. Do the work in a way that can be repeated.
- **Pass `ctx` on.** It ends when the job has run for too long or the worker has to stop. A handler that ignores it goes on in the background, and what it returns is ignored.

The documentation of `Worker` and `Handler` has the details. `ExampleWorker` is a complete program.

## Stores

`exyron.Storage` says what a store has to do. `memstore` is a store in the memory of one program, for tests. You can use `storagetest` to check the storage contract. A store with a server needs its own tests for format version mismatches and calls that fail partway through because the connection is lost.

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

The tests need no database. Two of them can also run as fuzz tests, `FuzzDecode` and `FuzzRoundTrip` in `internal/format`, and CI does so for 30 seconds. Two tests do random things for a moment, or for as long as `EXYRON_RANDOM_RUN` says: `TestRandomUse` in `memstore` lets many goroutines use one store, and `TestRandomTrouble` runs workers on a store that fails. For example: `EXYRON_RANDOM_RUN=1m go test -race -run RandomTrouble .` The lint rules are in `.golangci.yml`, and the version of golangci-lint is in `.github/workflows/ci.yml`.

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
