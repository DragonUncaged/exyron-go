# Go against Node

This program measures the Go version of Exyron against the [Node version](https://github.com/DragonUncaged/exyron), on one Redis and in the same way for both.

## How it is measured

One Go program adds the jobs, starts a worker of either version as a process of its own, and watches it from outside. `goworker` and `nodeworker` are the two workers. They change no setting: each has what a user gets by default, and Node runs with `NODE_ENV=production`.

- **Five rounds.** In each one every measurement is taken once with each version, one after the other, and another version goes first in the next round. The table has the median, the lowest and the highest.
- **Jobs a second.** All jobs are in the queue before a worker starts, added by the same program for both. The first fifth or so is a warm-up and is not counted. Each script that ends a job adds an entry to a stream in Redis, whichever version runs it, and the program reads how many there were. So neither worker does anything for the measurement.
- **The two handlers.** One does nothing and returns nothing. The other hashes a block of 1,048,576 bytes with SHA-256 and returns the hash, which is stored as the result. The block is made once when the worker starts and is not in the job.
- **Node on several cores.** A Node process computes on one core. So the hashing handler also runs with as many Node processes as there are cores, up to 10, with the 10 slots shared between them and their memory added up.
- **Memory.** It is what Linux counts as resident for the process, in `/proc`, and 1 MB is 1,000,000 bytes. "Waiting" is read 5 seconds after a worker with 100 slots has started on an empty queue. "Highest" is the highest value up to the end of the run, `VmHWM`. Where several processes are added up, the parts of the program file that they share are counted for each of them; `results.json` also has the value with those divided.
- **From adding to start.** The program adds 500 jobs a second, one by one, to a queue whose worker waits with 10 slots. The time runs from just before the call that adds the job to the first line of the handler. Both read the same clock of the system, `CLOCK_MONOTONIC`. The first 1,000 jobs are a warm-up, and 3,000 are counted.
- **Allocations.** They are counted for `redisstore` alone: one job is added, one is claimed, one is completed, each in a call of its own. Making the job is not part of it.
- **Checks.** After each run, every job has to be completed in its first run, with the right result, and the handler has to have run exactly once for each. Anything else ends the program with an error.

A target that compares with Node counts as met if the median of the five ratios meets it. If it does not, but the rounds disagree, the table says "within the noise". These rules and the targets were written down before the first run.

### Where the defaults differ

- The Node worker fetches jobs ahead: up to twice as many as it has slots, and at least 10. The Go worker claims a job only when it has a slot for it.
- The Node worker completes a job and claims the next one with a single call of Redis. The Go worker makes two.

## Results

The first run is under way.

## How to run it

It needs Linux, Go, `node`, a checkout of the Node project in which the packages `core` and `backend-redis` are built, and a Redis 7.0 or later that does nothing else. It refuses the ports 6379 and 5432, where a server with real data is likely to be, and removes only keys that it has made. From this folder:

```sh
redis-server --port 6390 --bind 127.0.0.1 --save '' --appendonly no &
EXYRON_REDIS_URL=redis://127.0.0.1:6390 EXYRON_NODE_PROJECT=<path to the Node project> go run . -results <folder>
```

The folder gets `table.md`, and `results.json` with every single value. With `-profiles` instead of `-results`, it writes profiles of the Go version and measures nothing.

`.github/workflows/bench.yml` does the same on GitHub. It can be started by hand, and runs for a pull request that changes this folder.
