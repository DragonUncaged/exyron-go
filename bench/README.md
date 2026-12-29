# Go against Node

This program measures the Go version of Exyron against the [Node version](https://github.com/DragonUncaged/exyron), on one Redis and in the same way for both.

## How it is measured

One Go program adds the jobs, starts a worker of either version as a process of its own, and watches it from outside. `goworker` and `nodeworker` are the two workers. They change no setting: each has what a user gets by default, and Node runs with `NODE_ENV=production`.

- **Cores.** Redis runs its scripts on one core, and it gets slower when the cores beside it are busy. Linux counts each thread of a core of the processor as a core, and two threads of one core slow each other down most of all. So on GitHub Redis has one core for itself, the other thread of the same core of the processor stays idle, and the measuring program and the workers of both versions have the rest: 2 of 4, which are the two threads of the other core of the processor. Otherwise the version whose threads run beside Redis more often slows it down more, and pays for it wherever Redis is the limit. Which threads belong together is read from Linux, since machines number them in different ways. The program prints who may use which cores, and with `-separate` it stops unless Redis has its own and the workers may use none of the threads beside it. Other programs of the machine may still run there, so the table says how busy those threads were.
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

These are the numbers of [this run](https://github.com/DragonUncaged/exyron-go/actions/runs/52429213822) on a machine of GitHub, which it shares with others.

- 29 December 2026, 01:58 UTC. AMD EPYC 7763, Linux 7.0.0.
- 4 cores as Linux counts them, which are 2 cores of the processor with 2 threads each. Redis has one thread (3), and the other thread of its core (2) is left idle. The workers and the measuring program have the two threads of the other core (0 and 1).
- The thread beside Redis was busy for 1.3% of the time in the median of the runs that count jobs, and for 8.4% at most, with whatever else the machine did.
- Go 1.27.5, Node 24.22.3, Redis 8.12.2.
- Commit 34d4c40 of this repository, and d33aa18 of the Node project.
- The load of the machine before each round was 2.98, 1.67, 1.35, 1.42 and 1.94.

| Measure | Go | Node | Go to Node | Target | Result |
|---|---|---|---|---|---|
| Jobs a second, doing nothing, 1 at once | 6260 (6186 to 6286) | 6489 (6177 to 6501) | 0.96 (0.96 to 1.02) | not below Node | within the noise: below Node in 4 of 5 rounds |
| Jobs a second, doing nothing, 10 at once | 27367 (26803 to 27618) | 24825 (24752 to 25094) | 1.10 (1.08 to 1.11) | not below Node | met |
| Jobs a second, doing nothing, 100 at once | 32619 (32380 to 32712) | 30817 (30452 to 31352) | 1.05 (1.04 to 1.07) | not below Node | met |
| Jobs a second, hashing 1 MB, 10 at once | 2604 (2593 to 2610) | 1372 (1366 to 1373) | 1.90 (1.90 to 1.90) | 3 times Node, on 8 cores | cannot be answered with 2 cores for the workers |
| The same, one Node process for each core | 2604 (2593 to 2610) | 2370 (2360 to 2379) | 1.10 (1.09 to 1.10) |  |  |
| Memory in MB, waiting for jobs | 10.2 (10.1 to 10.3) | 80.7 (80.1 to 80.8) | 0.13 (0.13 to 0.13) | under 20 MB and a third of Node | met |
| Highest memory in MB, doing nothing, 100 at once | 16.3 (16.0 to 16.4) | 265.7 (259.8 to 272.2) | 0.06 (0.06 to 0.06) | under 20 MB and a third of Node | met |
| Highest memory in MB, hashing, 10 at once | 15.4 (15.3 to 15.5) | 200.1 (199.5 to 201.0) | 0.08 (0.08 to 0.08) |  |  |
| The same, one Node process for each core, added up | 15.4 (15.3 to 15.5) | 283.5 (280.6 to 292.0) | 0.05 (0.05 to 0.06) |  |  |
| Milliseconds from adding to start, median | 0.353 (0.350 to 0.357) | 0.437 (0.435 to 0.443) | 0.81 (0.80 to 0.81) |  |  |
| Milliseconds from adding to start, 99th percentile | 0.491 (0.465 to 0.512) | 0.772 (0.694 to 1.008) | 0.64 (0.49 to 0.74) | not above Node | met |
| Allocations for each job in the store | 27.0 (27.0 to 27.0) |  |  | 45 or fewer | met |
| The same, completed with the claim of the next job | 26.0 (26.0 to 26.0) |  |  |  |  |

Each cell has the median of the five rounds, and the lowest and the highest. "Go to Node" is worked out for each round by itself.

### Which targets are met

- **Met:** jobs a second with 10 at once, where the Go version does 10% more than Node, and with 100 at once, where it does 5% more. The memory, both while waiting and at its highest. The 99th percentile of the time from adding a job to its start. The allocations, 27 for each job.
- **Missed:** jobs a second with 1 at once. Here it is 96% of Node, which the table calls within the noise, because one round of five was above Node. But the run before had 92% and was below Node in every round, so this target counts as missed.
- **Not answered:** whether hashing is 3 times as fast as Node. That target is for 8 cores or more, and the workers have 2 here, the two threads of one core of the processor. On those the Go version does 10% more than two Node processes. Against one Node process it can be 2 times at most, and it is 1.90 times here and 1.33 times in the run before, on a processor whose second thread adds less. So that line says more about the processor than about the library.

### What changed in the measurement

Redis already had a core for itself, as Linux counts cores. But that was one thread of a core of the processor, and the workers could use the other thread. Two threads of one core slow each other down, so the scripts of Redis took longer whenever something ran there. That was not the same for both versions: the Go runtime spreads the threads of a worker over all the cores it may use, and Linux kept the one busy thread of a Node process away from there more often.

[One run](https://github.com/DragonUncaged/exyron-go/actions/runs/52419631598) measured both layouts on the same machine, each twice and in turn. With 10 at once and the thread beside Redis in use, that thread was busy for 35% of the time with the Go version and for 14 to 17% with Node, and a job took 41.2 microseconds inside the scripts with the Go version against 31.4 to 32.1 with Node. With that thread idle a job took 27.6 to 27.7 against 28.5.

With the old layout the Go version did 0.98, 0.78 and 1.04 of Node's jobs a second with 1, 10 and 100 at once in that run, and with the new one 0.95, 1.09 and 1.03. The second time gave the same numbers to within 0.01.

The new layout makes the Go version look better with 10 at once. It is also the fairer one, for these reasons:

- Both versions run the same script once for each job, and send Redis the same 557 bytes for it. So a job should cost Redis the same inside the scripts, and with the idle thread it does, to within about 5% with the handler that does nothing, in all three runs below. With the old layout the difference was 28 to 31% with 10 at once.
- In real use Redis is mostly on another machine, where no worker can take time from its core.
- The old layout did not only cost the Go version. With 100 at once it was Node that kept the thread beside Redis busier, 45% of the time against 29%, and both versions did about 25% more jobs a second once it was idle. With one Node process and the hashing handler, the time inside the scripts went from 42 to 58 microseconds between rounds, with where Linux happened to put the process. With the idle thread it stays between 38.7 and 40.0.

What it costs is a core for the workers: they have 2 where they had 3, and the 2 are two threads of one core of the processor. In the run with both layouts that did this to each line:

- **1 at once:** from 0.98 to 0.95 of Node. A worker of the Go version uses several threads for one job, which now share one core of the processor. A job cost it 121.2 microseconds of processor time where it had cost 113.3, and Node's cost 85.6 where it had cost 89.6.
- **10 at once:** from 0.78 to 1.09 of Node. **100 at once:** from 1.04 to 1.03.
- **Hashing:** both versions do fewer jobs a second with fewer cores, 2,607 where the Go version did 3,900, and 2,387 where three Node processes did 3,570. The Go version stays at 1.09 of as many Node processes as there are cores. Against one Node process it went from 2.83 to 1.89, which is the lost core.
- **Memory and allocations:** the memory of the Go version stayed within 0.8 MB, and the allocations are the same.
- **From adding to start:** the median of the Go version went from 0.355 to 0.351 milliseconds, and its 99th percentile from 0.461 to 0.465.

The round before this one had taken Redis off the 4 cores that it shared with the workers. With shared cores the code of that time did 0.80, 0.90 and 0.85 of Node's jobs a second with 1, 10 and 100 at once, and with Redis on a thread of its own 0.96, 0.77 and 0.90. [The run that was here before](https://github.com/DragonUncaged/exyron-go/actions/runs/52354367439) had that layout and the same code of the library as today, with 0.90, 0.84 and 1.10.

### Why 1 at once is slower, and what the gap with 10 at once was

What each job cost, in microseconds of processor time, how many of those of Redis passed inside the scripts, as Redis counts them, calls of a script at Redis, and how many of those calls Redis found in one read from a connection:

| Measure | Version | Worker | Redis | Inside the scripts | Calls | Calls in a read |
|---|---|---|---|---|---|---|
| nothing at 1 | Go | 122.8 (122.1 to 124.5) | 75.3 (75.0 to 76.6) | 38.6 (38.5 to 39.3) | 1.00 (1.00 to 1.00) | 1.00 (1.00 to 1.00) |
| nothing at 1 | Node | 88.0 (87.6 to 92.5) | 75.8 (75.3 to 77.2) | 39.1 (38.8 to 40.0) | 1.00 (1.00 to 1.00) | 1.00 (1.00 to 1.00) |
| nothing at 10 | Go | 46.4 (45.9 to 48.0) | 35.7 (35.4 to 36.3) | 27.8 (27.7 to 28.2) | 1.00 (1.00 to 1.00) | 4.70 (4.66 to 4.70) |
| nothing at 10 | Node | 41.0 (40.7 to 41.6) | 37.8 (37.5 to 37.9) | 28.8 (28.6 to 28.9) | 1.00 (1.00 to 1.00) | 3.42 (3.30 to 3.50) |
| nothing at 100 | Go | 28.7 (28.7 to 29.3) | 30.6 (30.5 to 30.9) | 28.0 (27.9 to 28.2) | 1.00 (1.00 to 1.00) | 36.35 (36.30 to 36.38) |
| nothing at 100 | Node | 31.3 (29.9 to 32.2) | 30.0 (29.6 to 30.2) | 27.0 (26.6 to 27.1) | 1.00 (1.00 to 1.00) | 33.13 (32.88 to 33.32) |
| hash at 10 | Go | 747.7 (746.8 to 749.3) | 54.7 (54.3 to 56.8) | 36.0 (35.7 to 37.0) | 1.00 (1.00 to 1.00) | 3.10 (3.10 to 3.11) |
| hash at 10 | Node | 741.0 (740.1 to 744.6) | 67.3 (65.8 to 70.0) | 39.1 (38.7 to 41.7) | 1.00 (1.00 to 1.00) | 2.33 (2.31 to 2.35) |
| hash at 10 | Node, a process for each core | 819.2 (816.1 to 823.3) | 69.6 (69.2 to 71.6) | 41.1 (40.4 to 42.7) | 1.00 (1.00 to 1.00) | 1.29 (1.28 to 1.30) |

- **With 10 and 100 at once, Redis is the limit for the Go version.** Jobs a second times the time of Redis for each job shows how busy its core is: 98% and 100% with the Go version, and 94% and 92% with Node, whose own thread is full or nearly so by then. So what a job costs Redis decides how many the Go version can do. With 10 at once a job of the Go version costs Redis 35.7 microseconds against 37.8 of Node: 1.0 less inside the scripts, and 1.1 less outside them, where Redis reads and answers, because it finds 4.7 calls in one read against 3.4. With 100 at once it costs 30.6 against 30.0, and the Go version still does more jobs, because Redis is never idle with it.
- **The gap with 10 at once was the thread beside Redis.** This text used to say that a script took 3.3 microseconds longer for a job of the Go version with 10 at once, and that nobody had measured why. Three guesses were tested in the run with both layouts. The first held: with the thread beside Redis idle, the difference is gone, as written above. The second was that the calls of the Go version reach Redis in smaller pieces. It is the other way round: Redis found 5.0 calls of the Go version in one read against 4.4 of Node with the old layout, and 4.7 against 3.5 with the new one. The third was that the two workers send or store something else. They do not: with 10 at once, 557 bytes went to Redis for each job with either version, and a job that was handed out had 14 fields of 345 to 372 bytes with either, kept by Redis in the same way. The one difference is the one above under "Where the defaults differ": Node had 20 jobs handed out where the Go version had 10.
- **With 1 at once, the worker is the limit, and that of the Go version does more work.** Redis is busy only half of the time, and a job costs it the same with both versions, 75.3 against 75.8 microseconds. But it costs the worker of the Go version 122.8 microseconds of processor time against 88.0. A call goes from the goroutine of the job to one of the driver that writes, and comes back through one that reads. In the profile, 23% of the processor time of the worker goes into threads that fall asleep and wake up for that, 19% into writing to the connection and 11% into reading from it. Node does all of it in one thread, and has fetched the next jobs before, so it can go on with one of them while Redis answers.
- **With 100 at once the scripts take a little longer for the Go version**, 28.0 against 27.0 microseconds, and 18.3 against 17.5 in the run before. Why was not measured. One thing differs there: the Go version has 100 jobs handed out, which Redis keeps as one packed list, and Node has 200, which Redis keeps as a tree (`listpack` and `btree` in its words).

### The runs before

[The run before](https://github.com/DragonUncaged/exyron-go/actions/runs/52428807487) had the same commit and the same layout, on an Intel Xeon 6975P-C, which numbers its threads the other way: 1 and 3 are one core there, and 0 and 2 the other. The third column is the new layout in the run with both layouts, the first time, on the same kind of processor as this run and with the commit before. The memory and the allocations agree in all three. These are the others, as Go to Node:

| Measure | This run | The run before | The run with both layouts |
|---|---|---|---|
| Doing nothing, 1 at once | 0.96 (0.96 to 1.02) | 0.92 (0.92 to 0.93) | 0.95 (0.95 to 0.96) |
| Doing nothing, 10 at once | 1.10 (1.08 to 1.11) | 1.09 (1.08 to 1.10) | 1.09 (1.08 to 1.09) |
| Doing nothing, 100 at once | 1.05 (1.04 to 1.07) | 1.05 (1.05 to 1.07) | 1.03 (1.03 to 1.04) |
| Hashing, 10 at once | 1.90 (1.90 to 1.90) | 1.33 (1.33 to 1.34) | 1.89 (1.89 to 1.89) |
| Hashing, one Node process for each core | 1.10 (1.09 to 1.10) | 1.05 (1.04 to 1.05) | 1.09 (1.09 to 1.10) |
| Adding to start, median | 0.81 (0.80 to 0.81) | 1.06 (1.05 to 1.10) | 0.81 (0.80 to 0.82) |
| Adding to start, 99th percentile | 0.64 (0.49 to 0.74) | 0.58 (0.45 to 0.65) | 0.59 (0.51 to 0.91) |

Two results are other ones in the run before. With 1 at once it missed the target in every round. And the median of the time from adding a job to its start was above Node's, 0.341 against 0.317 milliseconds, where every other run so far had the Go version 13 to 21% below Node. There is no target for the median, and the one for the 99th percentile was met. Whether it comes from that processor or from two threads of one core on that processor was not measured: the run with both layouts was on the other kind, where the layout did not change the median.

In the run with both layouts, something else of the machine kept the thread beside Redis busy for 30% of the time in one round with the Go version and 100 at once. The time inside the scripts went from 28.1 to 32.9 microseconds in that round, and the jobs a second from 32,600 to 27,800. So the table now names the round in which that thread was busiest.

The processor decides a lot: this run did 6,260 jobs a second with 1 at once, and the run before 13,211 with the same code. So compare the two versions within a run, and not one run with another.

## How to run it

It needs Linux, Go, `node`, a checkout of the Node project in which the packages `core` and `backend-redis` are built, and a Redis 7.0 or later that does nothing else. It refuses the ports 6379 and 5432, where a server with real data is likely to be, and removes only keys that it has made. From this folder:

```sh
redis-server --port 6390 --bind 127.0.0.1 --save '' --appendonly no &
EXYRON_REDIS_URL=redis://127.0.0.1:6390 EXYRON_NODE_PROJECT=<path to the Node project> go run . -results <folder>
```

The folder gets `table.md`, and `results.json` with every single value. With `-profiles` instead of `-results`, it writes profiles of the Go version and measures nothing.

To give Redis a core of its own, look at `lscpu --extended` for the cores that are threads of one core of the processor. If 2 and 3 are, start Redis with `taskset --cpu-list 3` in front, leave 2 alone, and start the program with `taskset --cpu-list 0-1` in front and `-separate` behind `go run .`.

`.github/workflows/bench.yml` does the same on GitHub. It can be started by hand, and runs for a pull request that changes this folder.
