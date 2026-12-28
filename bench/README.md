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

These are the numbers of [this run](https://github.com/DragonUncaged/exyron-go/actions/runs/52265157220/attempts/2) on a machine of GitHub, which it shares with others:

- 28 December 2026, 09:35 UTC. Intel Xeon 6975P-C, 4 cores, Linux 7.0.0.
- Go 1.27.5, Node 24.22.3, Redis 8.12.2.
- Commit caae277 of this repository, and d33aa18 of the Node project.
- The load of the machine before each round was 1.70, 1.68, 1.35, 1.33 and 1.56.

| Measure | Go | Node | Go to Node | Target | Result |
|---|---|---|---|---|---|
| Jobs a second, doing nothing, 1 at once | 6914 (6825 to 6957) | 15117 (15004 to 15429) | 0.46 (0.45 to 0.46) | not below Node | missed |
| Jobs a second, doing nothing, 10 at once | 22372 (22351 to 22424) | 41378 (41205 to 41716) | 0.54 (0.54 to 0.54) | not below Node | missed |
| Jobs a second, doing nothing, 100 at once | 37701 (37552 to 37859) | 43014 (42862 to 44432) | 0.87 (0.85 to 0.88) | not below Node | missed |
| Jobs a second, hashing 1 MB, 10 at once | 4023 (4012 to 4040) | 1663 (1662 to 1665) | 2.42 (2.41 to 2.43) | 3 times Node, on 8 cores | cannot be answered with 4 cores |
| The same, one Node process for each core | 4023 (4012 to 4040) | 3851 (3844 to 3874) | 1.04 (1.04 to 1.05) |  |  |
| Memory in MB, waiting for jobs | 10.6 (10.6 to 10.7) | 80.8 (80.5 to 80.8) | 0.13 (0.13 to 0.13) | under 20 MB and a third of Node | met |
| Highest memory in MB, doing nothing, 100 at once | 18.0 (17.8 to 18.2) | 247.2 (245.0 to 249.8) | 0.07 (0.07 to 0.07) | under 20 MB and a third of Node | met |
| Highest memory in MB, hashing, 10 at once | 16.1 (15.9 to 16.4) | 198.8 (198.3 to 200.2) | 0.08 (0.08 to 0.08) |  |  |
| The same, one Node process for each core, added up | 16.1 (15.9 to 16.4) | 456.8 (455.7 to 458.3) | 0.04 (0.03 to 0.04) |  |  |
| Milliseconds from adding to start, median | 0.247 (0.246 to 0.248) | 0.285 (0.283 to 0.288) | 0.87 (0.86 to 0.87) |  |  |
| Milliseconds from adding to start, 99th percentile | 0.515 (0.474 to 0.521) | 0.852 (0.770 to 0.922) | 0.59 (0.51 to 0.67) | not above Node | met |
| Allocations for each job in the store | 74.0 (74.0 to 74.0) |  |  | 45 or fewer | missed |

Each cell has the median of the five rounds, and the lowest and the highest. "Go to Node" is worked out for each round by itself.

### Which targets are met

- **Met:** the memory, both while waiting and at its highest, and the 99th percentile of the time from adding a job to its start.
- **Missed:** jobs a second with a handler that does nothing. The Go version does about half as many as Node with 1 and with 10 at once, and 87% with 100 at once. Also missed: the allocations, 74 for each job and not 45.
- **Not answered:** whether hashing is 3 times as fast as Node. That target is for 8 cores or more, and this machine has 4. Here it is 2.42 times one Node process, and about the same as four of them. Those four need 457 MB, or 296 MB if what they share is counted once.

### Why the empty jobs are slower

What each job cost, in microseconds of processor time, and in calls of a script at Redis:

| Measure | Version | Worker | Redis | Calls |
|---|---|---|---|---|
| nothing at 1 | Go | 124.1 (123.3 to 124.8) | 70.2 (69.8 to 71.6) | 2.00 (2.00 to 2.00) |
| nothing at 1 | Node | 32.0 (31.7 to 32.4) | 35.7 (35.2 to 35.9) | 1.00 (1.00 to 1.00) |
| nothing at 10 | Go | 47.4 (47.3 to 47.5) | 34.4 (34.3 to 34.5) | 1.25 (1.25 to 1.25) |
| nothing at 10 | Node | 21.1 (20.8 to 21.4) | 23.2 (22.9 to 23.3) | 1.00 (1.00 to 1.00) |
| nothing at 100 | Go | 25.7 (25.5 to 26.0) | 22.2 (22.0 to 22.2) | 1.03 (1.03 to 1.03) |
| nothing at 100 | Node | 20.1 (19.5 to 20.2) | 22.4 (21.7 to 22.5) | 1.00 (1.00 to 1.00) |
| hash at 10 | Go | 866.2 (864.2 to 867.6) | 65.4 (64.3 to 65.7) | 1.46 (1.45 to 1.46) |
| hash at 10 | Node | 612.2 (611.2 to 613.1) | 45.9 (45.1 to 46.4) | 1.00 (1.00 to 1.00) |
| hash at 10 | Node, a process for each core | 905.5 (903.3 to 906.6) | 63.0 (61.8 to 64.2) | 1.00 (1.00 to 1.00) |

- **Two calls and not one.** With 1 at once, a job of the Go version waits for Redis twice, once to be completed and once for the next one to be claimed. That takes about twice as long as the one call of Node, and costs Redis twice the work.
- **Many goroutines for each call.** A call of the store goes through a goroutine of its own, and then through one of the driver that writes and one that reads. In the profile with 1 at once, about a third of the processor time of the worker goes into finding the next goroutine to run, with the threads that fall asleep and wake up for it.
- **Redis itself.** With 100 at once, the Go version claims many jobs in one call, and the cost at Redis is the same for both. Redis is then busy for about 84% of the time with the Go version and 96% with Node, so neither can get much further.

About 21 of the 74 allocations belong to the way in which each of the three calls is made, and about 12 to putting together the names of keys.

### The run before

[The run before](https://github.com/DragonUncaged/exyron-go/actions/runs/52265157220/attempts/1) had the same commit but another machine, an AMD EPYC 9V45 with 4 cores. The memory and the allocations agree. These do not:

| Measure | Go to Node, this run | Go to Node, the run before |
|---|---|---|
| Doing nothing, 1 at once | 0.46 (0.45 to 0.46) | 0.47 (0.47 to 0.48) |
| Doing nothing, 10 at once | 0.54 (0.54 to 0.54) | 0.50 (0.48 to 0.52) |
| Doing nothing, 100 at once | 0.87 (0.85 to 0.88) | 0.88 (0.85 to 1.02) |
| Hashing, 10 at once | 2.42 (2.41 to 2.43) | 2.74 (2.68 to 2.77) |
| Adding to start, median | 0.87 (0.86 to 0.87) | 0.91 (0.89 to 0.96) |
| Adding to start, 99th percentile | 0.59 (0.51 to 0.67) | 0.60 (0.41 to 1.39) |

Only one result is another one: with 100 at once, the run before counts as "within the noise", since Go was ahead in one of its five rounds. The 99th percentile was above Node in one round of that run, and its median met the target. The numbers of jobs a second are up to 22% higher there, in both versions, because the processor is another one. So compare the two versions within a run, and not one run with another.

## How to run it

It needs Linux, Go, `node`, a checkout of the Node project in which the packages `core` and `backend-redis` are built, and a Redis 7.0 or later that does nothing else. It refuses the ports 6379 and 5432, where a server with real data is likely to be, and removes only keys that it has made. From this folder:

```sh
redis-server --port 6390 --bind 127.0.0.1 --save '' --appendonly no &
EXYRON_REDIS_URL=redis://127.0.0.1:6390 EXYRON_NODE_PROJECT=<path to the Node project> go run . -results <folder>
```

The folder gets `table.md`, and `results.json` with every single value. With `-profiles` instead of `-results`, it writes profiles of the Go version and measures nothing.

`.github/workflows/bench.yml` does the same on GitHub. It can be started by hand, and runs for a pull request that changes this folder.
