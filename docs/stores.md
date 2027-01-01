# Stores

A store keeps the jobs. The client and the worker get the same one:

| Package | Keeps jobs in | For |
|---|---|---|
| `redisstore` | Redis 6.0.6 or later | programs that run for real |
| `memstore` | the memory of one program | tests |

There is no store for PostgreSQL or SQLite yet.

## Redis

```go
store, err := redisstore.Open(ctx, "redis://localhost:6379", redisstore.KeyPrefix("shop"))
if err != nil {
	return err
}
defer store.Close()
```

The URL can have a user, a password and a database: `redis://user:password@host:port/database`. Use `rediss://` for TLS. Redis Cluster does not work.

All programs with the same Redis and the same key prefix share their queues. The default prefix is `exyron`.

`redisstore` is a module of its own, so that only programs that use it need a Redis driver.

### Sharing queues with Node

The [Node version](https://github.com/DragonUncaged/exyron) stores jobs in the same format. Either version can add jobs that the other runs, and wait for their results. Give both the same Redis and the same prefix.

CI tests the two on one queue, with the oldest and the newest Redis. Each version:

- adds jobs for the other, and waits for the result of a job that the other runs
- does the next run of a job that failed in the other
- follows a pause that the other set
- finishes the jobs of the other after that one was killed
- leaves the other a job that runs for longer than a minute

### Connections and delays

The store uses one connection for all calls and opens others when it needs them:

- **For idle workers.** A worker with nothing to do waits at Redis for the next job, on a second connection that all its queues share. The first queue that waits sees a new job at once, the others within about a second.
- **For results.** While a program waits for results, Redis tells the store on a third connection that a job has ended. Such a message can get lost, so the store also asks once a second for the status of all jobs that somebody waits for, in one go. So `Call` sees the end of its job at once, or about a second later.

A call costs two reads of its job, and a short question for each second that it waits. The third connection closes a second or two after the last call.

## Memory

`memstore.New()` needs no server. Its jobs run only in the program that adds them, and are gone when it ends.

## Writing a store

A store implements [`exyron.Storage`](https://pkg.go.dev/github.com/DragonUncaged/exyron-go#Storage), whose comments say what each method has to do. The package `storagetest` checks that:

```go
func TestStore(t *testing.T) {
	storagetest.Run(t, func(t *testing.T) exyron.Storage { return open(t) })
}
```

A store with a server needs tests of its own for two more cases: a server that holds another version of the storage format, and a connection that breaks in the middle of a call.
