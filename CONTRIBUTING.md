# Contributing

## Building and testing

You need Go 1.26 or later. An older Go fetches the right version by itself, unless `GOTOOLCHAIN` is `local`.

```sh
go build ./...
go test -race ./...
golangci-lint run
```

These commands cover the main module. Its tests need no database. `.golangci.yml` has the lint rules, and `.github/workflows/ci.yml` has the version of golangci-lint.

Every folder with a `go.mod` is a module of its own. CI builds, tests and lints all of them. Here is how to test the others:

| Folder | What it tests | Needs |
|---|---|---|
| `redisstore` | the store for Redis | `EXYRON_REDIS_URL` |
| `rpc` | the gRPC server, its callers and its workers in one process | nothing |
| `internal/rpcredis` | the gRPC server on Redis, with workers that reach only the server | `EXYRON_REDIS_URL` |
| `internal/interop` | Go and Node on one queue | `EXYRON_REDIS_URL`, `EXYRON_NODE_PROJECT` and `node` |
| `examples` | the example programs, as processes of their own | `EXYRON_REDIS_URL` |

```sh
EXYRON_REDIS_URL=redis://localhost:6390 go -C redisstore test -race ./...
```

- **`EXYRON_REDIS_URL`** names a Redis that the tests may write to. Without it they are skipped. They refuse port 6379, where a Redis with real data is likely to be. They remove what they have written, except for the examples, which leave their keys under the prefix `exyron-examples`.
- **`EXYRON_NODE_PROJECT`** is the absolute path of a checkout of the [Node project](https://github.com/DragonUncaged/exyron) in which the packages `core` and `backend-redis` are built. Without it the test is skipped. `ci.yml` names the commit that CI uses. The test takes about two minutes, because the job of a killed program is free only after one, and another job has to run for longer than that.

`internal/rpcredis` is a module of its own so that `rpc` does not require the Redis client.

`bench/` measures the Go version against the Node version. [Its page](bench/README.md) says how to run it.

### Tests with something special

- `TestReadmeProgram` runs the first Go program in `README.md`, so that one has to stay complete.
- `FuzzDecode` and `FuzzRoundTrip` in `internal/format` can also run as fuzz tests. CI fuzzes for 30 seconds.
- `TestRandomUse` in `memstore` lets many goroutines use one store. `TestRandomTrouble` in the main folder runs workers on a store that fails. Both do random things for a moment, or for as long as `EXYRON_RANDOM_RUN` says:

```sh
EXYRON_RANDOM_RUN=1m go test -race -run RandomTrouble .
```

## Releases

The library, `redisstore` and `rpc` get the same version on the same commit. `redisstore` uses internal packages of the library. `rpc` uses only its public API, but that can change while the version starts with v0.

`.github/install/check.sh` installs the three modules in a new module outside the checkout, as a user does, and runs programs with them. CI runs it for each change with the modules of that change, and again with the published ones after a release.

## The storage format

`spec/` holds the format in which jobs are stored. It is what lets the Go and the Node version share a queue. `spec/FORMAT.md` describes it. The Redis scripts, the SQL schemas and the test data beside it are part of it.

**Do not edit these files here.** They are a copy, and the Node project has the original. `spec/MANIFEST` lists the commit they come from and a SHA-256 for each file, and a test fails when a file does not match. The Go files in `spec/` belong to this project and are not in the manifest.

To renew the copy, check out the commit that you want in the Node project, and run this in the main folder of this repository:

```sh
go run ./internal/specsync <path to the Node project>
```

It refuses to run while the Node project has uncommitted changes under `spec/`. If the version of the format changed, a test fails until you change `Major` and `Minor` in `spec/spec.go` too.
