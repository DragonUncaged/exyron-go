# Go against Node

This program measures the Go version of Exyron against the [Node version](https://github.com/DragonUncaged/exyron), on one Redis and in the same way for both.

## How it is measured

One Go program adds the jobs, starts a worker of either version as a process of its own, and watches it from outside. `goworker` and `nodeworker` are the two workers. They change no setting: each has what a user gets by default, and Node runs with `NODE_ENV=production`.

- **Cores.** Redis runs its scripts on one core, and it gets slower when the cores beside it are busy. So on GitHub Redis has one core for itself, and the measuring program and the workers of both versions have the others: 3 of 4. Otherwise a version that uses more cores would slow Redis down more, and pay for it wherever Redis is the limit. The program prints who may use which cores, and with `-separate` it stops unless Redis has its own.
- **Five rounds.** In each one every measurement is taken once with each version, one after the other, and another version goes first in the next round. The table has the median, the lowest and the highest.
- **Jobs a second.** All jobs are in the queue before a worker starts, added by the same program for both. The first fifth or so is a warm-up and is not counted. Each script that ends a job adds an entry to a stream in Redis, whichever version runs it, and the program reads how many there were. So neither worker does anything for the measurement.
- **The two handlers.** One does nothing and returns nothing. The other hashes a block of 1,048,576 bytes with SHA-256 and returns the hash, which is stored as the result. The block is made once when the worker starts and is not in the job.
- **Node on several cores.** A Node process computes on one core. So the hashing handler also runs with as many Node processes as the workers have cores, up to 10, with the 10 slots shared between them and their memory added up.
- **Memory.** It is what Linux counts as resident for the process, in `/proc`, and 1 MB is 1,000,000 bytes. "Waiting" is read 5 seconds after a worker with 100 slots has started on an empty queue. "Highest" is the highest value up to the end of the run, `VmHWM`. Where several processes are added up, the parts of the program file that they share are counted for each of them; `results.json` also has the value with those divided.
- **From adding to start.** The program adds 500 jobs a second, one by one, to a queue whose worker waits with 10 slots. The time runs from just before the call that adds the job to the first line of the handler. Both read the same clock of the system, `CLOCK_MONOTONIC`. The first 1,000 jobs are a warm-up, and 3,000 are counted.
- **Allocations.** They are counted for `redisstore` alone: one job is added, one is claimed, one is completed, each in a call of its own. A second line counts a job that is added, and then completed in the same call that claims the next one, as a worker does it. Making the job is not part of either.
- **Checks.** After each run, every job has to be completed in its first run, with the right result, and the handler has to have run exactly once for each. Anything else ends the program with an error.

A target that compares with Node counts as met if the median of the five ratios meets it. If it does not, but the rounds disagree, the table says "within the noise". These rules and the targets were written down before the first run.

### Where the defaults differ

The Node worker fetches jobs ahead: up to twice as many as it has slots, and at least 10. The Go worker claims a job only when it has a slot for it. Both complete a job and claim the next one with a single call of Redis.

## Results

These are the numbers of [this run](https://github.com/DragonUncaged/exyron-go/actions/runs/52298652365) on a machine of GitHub, which it shares with others. In that run Redis and the workers still shared all 4 cores.

- 28 December 2026, 12:51 UTC. Intel Xeon Platinum 8573C, 4 cores, Linux 7.0.0.
- Go 1.27.5, Node 24.22.3, Redis 8.12.2.
- Commit 04f8154 of this repository, and d33aa18 of the Node project.
- The load of the machine before each round was 2.45, 1.73, 1.93, 1.70 and 1.45.

| Measure | Go | Node | Go to Node | Target | Result |
|---|---|---|---|---|---|
| Jobs a second, doing nothing, 1 at once | 8240 (7987 to 8355) | 10331 (10037 to 10492) | 0.80 (0.79 to 0.81) | not below Node | missed |
| Jobs a second, doing nothing, 10 at once | 27262 (27154 to 27706) | 30317 (29548 to 31132) | 0.90 (0.89 to 0.92) | not below Node | missed |
| Jobs a second, doing nothing, 100 at once | 30306 (30132 to 30648) | 35442 (34752 to 35535) | 0.85 (0.85 to 0.87) | not below Node | missed |
| Jobs a second, hashing 1 MB, 10 at once | 3250 (3235 to 3300) | 1278 (1275 to 1299) | 2.54 (2.54 to 2.55) | 3 times Node, on 8 cores | cannot be answered with 4 cores |
| The same, one Node process for each core | 3250 (3235 to 3300) | 2993 (2972 to 3031) | 1.09 (1.09 to 1.09) |  |  |
| Memory in MB, waiting for jobs | 10.8 (10.7 to 10.8) | 80.5 (80.2 to 81.0) | 0.13 (0.13 to 0.13) | under 20 MB and a third of Node | met |
| Highest memory in MB, doing nothing, 100 at once | 17.0 (16.9 to 17.1) | 244.6 (240.0 to 247.0) | 0.07 (0.07 to 0.07) | under 20 MB and a third of Node | met |
| Highest memory in MB, hashing, 10 at once | 16.1 (15.9 to 16.1) | 198.4 (195.7 to 198.7) | 0.08 (0.08 to 0.08) |  |  |
| The same, one Node process for each core, added up | 16.1 (15.9 to 16.1) | 463.3 (455.0 to 464.6) | 0.03 (0.03 to 0.04) |  |  |
| Milliseconds from adding to start, median | 0.357 (0.347 to 0.378) | 0.366 (0.351 to 0.370) | 0.99 (0.97 to 1.03) |  |  |
| Milliseconds from adding to start, 99th percentile | 0.511 (0.497 to 0.545) | 0.654 (0.624 to 0.686) | 0.78 (0.77 to 0.82) | not above Node | met |
| Allocations for each job in the store | 43.0 (43.0 to 43.0) |  |  | 45 or fewer | met |
| The same, completed with the claim of the next job | 38.0 (38.0 to 38.0) |  |  |  |  |

Each cell has the median of the five rounds, and the lowest and the highest. "Go to Node" is worked out for each round by itself.

### Which targets are met

- **Met:** the memory, both while waiting and at its highest, the 99th percentile of the time from adding a job to its start, and the allocations, 43 for each job.
- **Missed:** jobs a second with a handler that does nothing. The Go version does 80% as many as Node with 1 at once, 90% with 10 and 85% with 100. With 100 at once, the run before met the target.
- **Not answered:** whether hashing is 3 times as fast as Node. That target is for 8 cores or more, and this machine has 4. Here it is 2.54 times one Node process, and a little more than four of them. Those four need 463 MB, or 301 MB if what they share is counted once.

### Why the empty jobs are slower

What each job cost, in microseconds of processor time, and in calls of a script at Redis:

| Measure | Version | Worker | Redis | Calls |
|---|---|---|---|---|
| nothing at 1 | Go | 81.7 (80.7 to 84.0) | 60.6 (59.4 to 62.6) | 1.00 (1.00 to 1.00) |
| nothing at 1 | Node | 47.3 (46.5 to 48.5) | 49.7 (48.9 to 51.5) | 1.00 (1.00 to 1.00) |
| nothing at 10 | Go | 40.3 (39.6 to 41.1) | 36.3 (35.7 to 36.4) | 1.00 (1.00 to 1.00) |
| nothing at 10 | Node | 29.9 (29.2 to 30.4) | 31.5 (30.7 to 32.4) | 1.00 (1.00 to 1.00) |
| nothing at 100 | Go | 32.7 (32.3 to 33.9) | 33.0 (32.5 to 33.1) | 1.00 (1.00 to 1.00) |
| nothing at 100 | Node | 26.2 (26.0 to 26.7) | 27.1 (27.0 to 27.6) | 1.00 (1.00 to 1.00) |
| hash at 10 | Go | 1121.9 (1104.8 to 1122.3) | 81.0 (79.8 to 82.6) | 1.00 (1.00 to 1.00) |
| hash at 10 | Node | 797.2 (785.1 to 799.0) | 59.0 (57.3 to 61.8) | 1.00 (1.00 to 1.00) |
| hash at 10 | Node, a process for each core | 1157.3 (1143.2 to 1161.8) | 88.5 (86.3 to 90.4) | 1.00 (1.00 to 1.00) |

- **Redis has no time left.** With 10 and with 100 at once, Redis is busy for 99% of the time or more with the Go version, and for about 96% with Node. It runs scripts on one core, so what a job costs there decides how many there can be. Both versions run the same script once for each job, but a job of the Go version costs Redis 15 to 22% more in this run. The likely reason is that its calls reach Redis in smaller pieces, each of which has to be read and answered by itself. That was not measured.
- **Waiting for each answer.** With 1 at once, the Go worker has nothing to do until Redis has answered. The Node worker has fetched the next jobs before, and can go on with one of them.
- **Goroutines that wake each other.** A call goes from the goroutine of the job to one of the driver that writes, and comes back through one that reads. In the profile with 1 at once, about 19% of the processor time of the worker goes into threads that fall asleep and wake up for that, and 16% into writing to the connection. With 100 at once, the threads need only 2%.

### The run before

[The run before](https://github.com/DragonUncaged/exyron-go/actions/runs/52296699565) had the same commit but another machine, an Intel Xeon 6975P-C with 4 cores. The memory and the allocations agree. These are the others:

| Measure | Go to Node, this run | Go to Node, the run before |
|---|---|---|
| Doing nothing, 1 at once | 0.80 (0.79 to 0.81) | 0.81 (0.80 to 0.85) |
| Doing nothing, 10 at once | 0.90 (0.89 to 0.92) | 0.94 (0.93 to 0.96) |
| Doing nothing, 100 at once | 0.85 (0.85 to 0.87) | 1.00 (0.99 to 1.02) |
| Hashing, 10 at once | 2.54 (2.54 to 2.55) | 2.52 (2.50 to 2.54) |
| Adding to start, median | 0.99 (0.97 to 1.03) | 0.84 (0.83 to 0.86) |
| Adding to start, 99th percentile | 0.78 (0.77 to 0.82) | 0.64 (0.57 to 0.73) |

One result is another one: with 100 at once, the run before was level with Node and met the target. The numbers of jobs a second are up to 51% higher there, because the processor is another one, and the processor also changes how close the two versions are. So compare the two versions within a run, and not one run with another.

## How to run it

It needs Linux, Go, `node`, a checkout of the Node project in which the packages `core` and `backend-redis` are built, and a Redis 7.0 or later that does nothing else. It refuses the ports 6379 and 5432, where a server with real data is likely to be, and removes only keys that it has made. From this folder:

```sh
redis-server --port 6390 --bind 127.0.0.1 --save '' --appendonly no &
EXYRON_REDIS_URL=redis://127.0.0.1:6390 EXYRON_NODE_PROJECT=<path to the Node project> go run . -results <folder>
```

The folder gets `table.md`, and `results.json` with every single value. With `-profiles` instead of `-results`, it writes profiles of the Go version and measures nothing.

To give Redis a core of its own on a machine with 4, start it with `taskset --cpu-list 3` in front, and the program with `taskset --cpu-list 0-2` in front and `-separate` behind `go run .`.

`.github/workflows/bench.yml` does the same on GitHub. It can be started by hand, and runs for a pull request that changes this folder.
