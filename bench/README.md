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

These are the numbers of [this run](https://github.com/DragonUncaged/exyron-go/actions/runs/52354367439) on a machine of GitHub, which it shares with others.

- 28 December 2026, 18:07 UTC. AMD EPYC 9V45, Linux 7.0.0.
- 4 cores: the workers and the measuring program may use 3 of them (0 to 2), and Redis has the fourth for itself. The 4 are 2 cores with 2 threads each, so the one of Redis is a thread that still shares its core with a thread of the workers.
- Go 1.27.5, Node 24.22.3, Redis 8.12.2.
- Commit a222911 of this repository, and d33aa18 of the Node project.
- The load of the machine before each round was 1.36, 1.27, 1.61, 1.51 and 1.32.

| Measure | Go | Node | Go to Node | Target | Result |
|---|---|---|---|---|---|
| Jobs a second, doing nothing, 1 at once | 15929 (15454 to 15997) | 17427 (17008 to 18147) | 0.90 (0.86 to 0.94) | not below Node | missed |
| Jobs a second, doing nothing, 10 at once | 44432 (43827 to 45095) | 52688 (51489 to 53505) | 0.84 (0.83 to 0.88) | not below Node | missed |
| Jobs a second, doing nothing, 100 at once | 53323 (52225 to 55095) | 48417 (47120 to 49331) | 1.10 (1.06 to 1.17) | not below Node | met |
| Jobs a second, hashing 1 MB, 10 at once | 4922 (4877 to 4945) | 1942 (1861 to 1966) | 2.55 (2.52 to 2.62) | 3 times Node, on 8 cores | cannot be answered with 3 cores for the workers |
| The same, one Node process for each core | 4922 (4877 to 4945) | 4640 (4505 to 4688) | 1.06 (1.05 to 1.08) |  |  |
| Memory in MB, waiting for jobs | 10.5 (10.5 to 10.6) | 80.8 (80.4 to 81.2) | 0.13 (0.13 to 0.13) | under 20 MB and a third of Node | met |
| Highest memory in MB, doing nothing, 100 at once | 16.8 (16.6 to 17.1) | 264.8 (251.4 to 274.1) | 0.06 (0.06 to 0.07) | under 20 MB and a third of Node | met |
| Highest memory in MB, hashing, 10 at once | 16.0 (15.8 to 16.1) | 198.8 (197.3 to 200.2) | 0.08 (0.08 to 0.08) |  |  |
| The same, one Node process for each core, added up | 16.0 (15.8 to 16.1) | 408.3 (405.1 to 417.5) | 0.04 (0.04 to 0.04) |  |  |
| Milliseconds from adding to start, median | 0.164 (0.162 to 0.171) | 0.197 (0.191 to 0.202) | 0.85 (0.81 to 0.86) |  |  |
| Milliseconds from adding to start, 99th percentile | 0.568 (0.304 to 0.660) | 0.942 (0.360 to 1.285) | 0.70 (0.24 to 1.58) | not above Node | met |
| Allocations for each job in the store | 27.0 (27.0 to 27.0) |  |  | 45 or fewer | met |
| The same, completed with the claim of the next job | 26.0 (26.0 to 26.0) |  |  |  |  |

Each cell has the median of the five rounds, and the lowest and the highest. "Go to Node" is worked out for each round by itself.

### Which targets are met

- **Met:** jobs a second with 100 at once, where the Go version does 10% more than Node. The memory, both while waiting and at its highest. The 99th percentile of the time from adding a job to its start, by the median of the five rounds; single rounds went from a quarter of Node's time to one and a half times. The allocations, 27 for each job, where there were 43.
- **Missed:** jobs a second with 1 at once, 90% of Node, and with 10 at once, 84%.
- **Not answered:** whether hashing is 3 times as fast as Node. That target is for 8 cores or more, and the workers have 3 here. It is 2.55 times one Node process, and 6% more than three of them. Those three need 408 MB, or 300 MB if what they share is counted once.

### What changed in the measurement

Until now Redis and the workers shared all 4 cores. A worker that uses more cores then takes more time from Redis, and loses wherever Redis is the limit, which says more about the machine than about the library. So Redis now has one core for itself and the workers have the other 3, and the table below has a new column for the time that Redis spends inside the scripts.

With shared cores, the code before the changes of this round did 0.80, 0.90 and 0.85 of Node's jobs a second with 1, 10 and 100 at once. The same code with Redis on its own core did 0.96, 0.77 and 0.90.

### Why 1 and 10 at once are slower

What each job cost, in microseconds of processor time, how many of those of Redis passed inside the scripts, as Redis counts them, and calls of a script at Redis:

| Measure | Version | Worker | Redis | Inside the scripts | Calls |
|---|---|---|---|---|---|
| nothing at 1 | Go | 46.1 (45.6 to 46.9) | 32.5 (32.3 to 33.5) | 15.4 (15.3 to 15.8) | 1.00 (1.00 to 1.00) |
| nothing at 1 | Node | 29.3 (28.2 to 30.5) | 32.5 (30.8 to 33.4) | 15.6 (14.6 to 15.8) | 1.00 (1.00 to 1.00) |
| nothing at 10 | Go | 23.4 (22.2 to 23.8) | 22.2 (22.0 to 22.6) | 17.5 (17.4 to 17.9) | 1.00 (1.00 to 1.00) |
| nothing at 10 | Node | 19.6 (19.1 to 20.0) | 17.9 (17.6 to 18.3) | 14.2 (14.0 to 14.6) | 1.00 (1.00 to 1.00) |
| nothing at 100 | Go | 15.7 (15.2 to 16.9) | 18.7 (18.1 to 19.1) | 17.0 (16.5 to 17.4) | 1.00 (1.00 to 1.00) |
| nothing at 100 | Node | 21.0 (20.8 to 21.5) | 19.5 (19.3 to 19.7) | 17.3 (17.3 to 17.7) | 1.00 (1.00 to 1.00) |
| hash at 10 | Go | 591.1 (586.7 to 597.1) | 36.6 (36.3 to 37.9) | 25.1 (24.7 to 26.2) | 1.00 (1.00 to 1.00) |
| hash at 10 | Node | 524.6 (518.0 to 548.0) | 42.1 (32.1 to 48.7) | 26.4 (19.6 to 32.0) | 1.00 (1.00 to 1.00) |
| hash at 10 | Node, a process for each core | 634.8 (628.5 to 642.9) | 47.9 (46.6 to 50.8) | 29.0 (28.5 to 32.3) | 1.00 (1.00 to 1.00) |

- **With 10 and 100 at once, Redis is the limit.** Jobs a second times the time of Redis for each job shows how busy its core is: 99% with the Go version, and 94% with Node. So what a job costs Redis decides how many there can be. With 100 at once a job of the Go version costs Redis a little less than one of Node, 18.7 against 19.5 microseconds, and the Go version does more of them. With 10 at once it costs 24% more, 22.2 against 17.9.
- **Most of that is inside the scripts.** This text used to suppose that the calls of the Go version reach Redis in smaller pieces, each of which Redis has to read and answer by itself. The new column shows that this is the smaller part. Of the 4.3 microseconds more with 10 at once, 1.0 is outside the scripts, where Redis reads and answers, and 3.3 are inside them, although both versions run the same script once for each job. Why the script takes longer there was not measured. Sending calls together did help: before the worker did that, a job cost Redis 33 to 35% more with 10 at once in three runs, and since then 19 to 24% in three runs.
- **With 1 at once, the worker waits for its own threads.** Redis is busy only half of the time, and a job costs it the same with both versions. But a call goes from the goroutine of the job to one of the driver that writes, and comes back through one that reads. In the profile, 26% of the processor time of the worker goes into threads that fall asleep and wake up for that, 24% into writing to the connection and 18% into reading from it. Node does all of it in one thread, and has fetched the next jobs before, so it can go on with one of them while Redis answers.

### The runs before

Two more runs had the same commit. [The run before](https://github.com/DragonUncaged/exyron-go/actions/runs/52352306329) had the same kind of processor, and [the first one](https://github.com/DragonUncaged/exyron-go/actions/runs/52350088952) an Intel Xeon 6973P-C. The memory and the allocations agree in all three. These are the others:

| Measure | Go to Node, this run | The run before | The first one |
|---|---|---|---|
| Doing nothing, 1 at once | 0.90 (0.86 to 0.94) | 0.92 (0.88 to 0.94) | 0.89 (0.89 to 0.90) |
| Doing nothing, 10 at once | 0.84 (0.83 to 0.88) | 0.85 (0.83 to 0.88) | 0.88 (0.86 to 0.90) |
| Doing nothing, 100 at once | 1.10 (1.06 to 1.17) | 1.11 (1.10 to 1.14) | 0.92 (0.89 to 0.95) |
| Hashing, 10 at once | 2.55 (2.52 to 2.62) | 2.51 (2.50 to 2.56) | 2.26 (2.22 to 2.39) |
| Adding to start, median | 0.85 (0.81 to 0.86) | 0.82 (0.81 to 0.92) | 0.87 (0.81 to 0.89) |
| Adding to start, 99th percentile | 0.70 (0.24 to 1.58) | 1.12 (0.24 to 1.86) | 0.70 (0.69 to 0.71) |

Two results are other ones. With 100 at once, the first run missed the target. And in the run before, the 99th percentile was above Node's in 3 of 5 rounds, which its table calls within the noise: in both runs on this kind of processor, single rounds of either version had a 99th percentile of two to four times that of other rounds.

With 1 at once the processor decides a lot. Three earlier runs of this round, before calls were sent together, had 0.96, 0.96 and 0.99 on two older kinds of processor, and these three have 0.89 to 0.92 on two newer ones. No run had the same kind of processor with and without that change. The profiles show that the driver never waits for other calls when there is only one, so the machines are the likely reason, but that is not proven. So compare the two versions within a run, and not one run with another.

## How to run it

It needs Linux, Go, `node`, a checkout of the Node project in which the packages `core` and `backend-redis` are built, and a Redis 7.0 or later that does nothing else. It refuses the ports 6379 and 5432, where a server with real data is likely to be, and removes only keys that it has made. From this folder:

```sh
redis-server --port 6390 --bind 127.0.0.1 --save '' --appendonly no &
EXYRON_REDIS_URL=redis://127.0.0.1:6390 EXYRON_NODE_PROJECT=<path to the Node project> go run . -results <folder>
```

The folder gets `table.md`, and `results.json` with every single value. With `-profiles` instead of `-results`, it writes profiles of the Go version and measures nothing.

To give Redis a core of its own on a machine with 4, start it with `taskset --cpu-list 3` in front, and the program with `taskset --cpu-list 0-2` in front and `-separate` behind `go run .`.

`.github/workflows/bench.yml` does the same on GitHub. It can be started by hand, and runs for a pull request that changes this folder.
