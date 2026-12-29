package main

import (
	"context"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"runtime"
	"runtime/pprof"
	"slices"
	"strings"
	"time"

	exyron "github.com/DragonUncaged/exyron-go"
	"github.com/DragonUncaged/exyron-go/bench/internal/work"
)

const (
	perSecond = 500 // jobs that are added in a second to measure the time until the start

	settle     = 5 * time.Second // from the start of a worker until its memory while waiting is read
	runLimit   = 3 * time.Minute // for one run, with adding, checking and removing its jobs
	closeLimit = time.Minute
)

// measure is one measurement. The names are those in results.json.
type measure struct {
	name     string
	how      func(b *bench, ctx context.Context, m measure, v version) (Run, error)
	versions []version
	kind     work.Kind
	slots    int
	// warmUp is how many jobs run before the clock starts, and jobs is how many are counted.
	warmUp, jobs int
}

const (
	nothing1    = "nothing at 1"
	nothing10   = "nothing at 10"
	nothing100  = "nothing at 100"
	hash10      = "hash at 10"
	waiting     = "waiting"
	start       = "start"
	allocations = "allocations"
)

func measures() []measure {
	both := []version{inGo, inNode}
	return []measure{
		{name: nothing1, how: (*bench).throughput, versions: both, kind: work.Nothing, slots: 1, warmUp: 20_000, jobs: 90_000},
		{name: nothing10, how: (*bench).throughput, versions: both, kind: work.Nothing, slots: 10, warmUp: 50_000, jobs: 200_000},
		{name: nothing100, how: (*bench).throughput, versions: both, kind: work.Nothing, slots: 100, warmUp: 50_000, jobs: 250_000},
		{name: hash10, how: (*bench).throughput, versions: []version{inGo, inNode, inNodes}, kind: work.Hash, slots: 10, warmUp: 4_000, jobs: 20_000},
		{name: waiting, how: (*bench).waiting, versions: both, kind: work.Nothing, slots: 100},
		{name: start, how: (*bench).start, versions: both, kind: work.Clock, slots: 10, warmUp: 1_000, jobs: 3_000},
		{name: allocations, how: (*bench).allocations, versions: []version{inGo}, warmUp: 1_000, jobs: 5_000},
	}
}

// Run is what one measurement gave with one version. What was not measured is left out.
type Run struct {
	Measure string  `json:"measure"`
	Version version `json:"version"`
	Slots   []int   `json:"slots,omitempty"` // of each process
	WarmUp  int     `json:"warmUp,omitempty"`
	Jobs    int     `json:"jobs,omitempty"` // without those of the warm-up

	Seconds       float64 `json:"seconds,omitempty"`
	JobsPerSecond float64 `json:"jobsPerSecond,omitempty"`

	// The cost of each job.
	WorkerMicroseconds float64 `json:"workerMicroseconds,omitempty"` // processor time of all worker processes
	RedisMicroseconds  float64 `json:"redisMicroseconds,omitempty"`  // processor time of Redis
	ScriptMicroseconds float64 `json:"scriptMicroseconds,omitempty"` // the time of Redis inside the scripts
	Scripts            float64 `json:"scripts,omitempty"`            // calls of a script

	// What Redis counts about its loop for each job, without the commands of this program.
	Cycles            float64 `json:"cycles,omitempty"`
	AwakeMicroseconds float64 `json:"awakeMicroseconds,omitempty"` // the time of Redis between two waits
	Reads             float64 `json:"reads,omitempty"`             // from a connection
	Writes            float64 `json:"writes,omitempty"`            // to a connection
	BytesIn           float64 `json:"bytesIn,omitempty"`
	BytesOut          float64 `json:"bytesOut,omitempty"`
	// Together is how many scripts Redis found in one read.
	Together float64 `json:"together,omitempty"`
	// Busy is the part of the time for which each core of the machine was busy, with whatever ran on
	// it, and BesideRedis is the mean of those that are threads beside Redis.
	Busy        map[int]float64 `json:"busy,omitempty"`
	BesideRedis float64         `json:"besideRedis,omitempty"`
	Stored      *Stored         `json:"stored,omitempty"`

	Memory []Memory `json:"memory,omitempty"` // of each process, at the end of the run

	AddedPerSecond float64 `json:"addedPerSecond,omitempty"`
	Median         float64 `json:"medianMilliseconds,omitempty"` // from adding a job to its start
	P99            float64 `json:"p99Milliseconds,omitempty"`
	Waits          []int64 `json:"waitsNanoseconds,omitempty"` // of each job, in the order of the starts

	Allocations *Allocations `json:"allocations,omitempty"`
}

// Allocations is how often the store allocates memory for each job.
type Allocations struct {
	Add      float64 `json:"add"`
	Claim    float64 `json:"claim"`
	Complete float64 `json:"complete"`

	// In one call, as a worker does it that has the next job to do.
	CompleteAndClaim float64 `json:"completeAndClaim"`
}

func (a Allocations) total() float64 { return a.Add + a.Claim + a.Complete }

func (a Allocations) chained() float64 { return a.Add + a.CompleteAndClaim }

// String returns a line for the log.
func (r Run) String() string {
	var text strings.Builder
	fmt.Fprintf(&text, "%-14s %-5s", r.Measure, r.Version)
	if r.JobsPerSecond > 0 {
		fmt.Fprintf(&text, "  %.0f jobs/s in %.1f s, for each job: worker %.1f µs, Redis %.1f µs with %.1f µs inside %.2f scripts",
			r.JobsPerSecond, r.Seconds, r.WorkerMicroseconds, r.RedisMicroseconds, r.ScriptMicroseconds, r.Scripts)
	}
	if len(r.Memory) > 0 {
		fmt.Fprintf(&text, "  memory %.1f MB, highest %.1f MB, with shared parts divided %.1f MB",
			sum(r.Memory, Memory.now), sum(r.Memory, Memory.highest), sum(r.Memory, Memory.proportional))
	}
	if r.Reads > 0 {
		fmt.Fprintf(&text, "\n      Redis for each job: %.2f cycles of its loop, %.1f µs between two waits, %.2f reads with %.2f scripts in each, "+
			"%.2f writes, %.0f bytes in and %.0f out", r.Cycles, r.AwakeMicroseconds, r.Reads, r.Together, r.Writes, r.BytesIn, r.BytesOut)
	}
	if len(r.Busy) > 0 {
		text.WriteString("\n      busy:")
		for _, core := range slices.Sorted(maps.Keys(r.Busy)) {
			fmt.Fprintf(&text, " core %d for %.0f%%,", core, 100*r.Busy[core])
		}
		fmt.Fprintf(&text, " the threads beside Redis for %.0f%%", 100*r.BesideRedis)
	}
	if r.Stored != nil {
		fmt.Fprintf(&text, "\n      in Redis: %s", *r.Stored)
	}
	if len(r.Waits) > 0 {
		fmt.Fprintf(&text, "  median %.3f ms, 99th %.3f ms, %.0f added/s", r.Median, r.P99, r.AddedPerSecond)
	}
	if r.Allocations != nil {
		fmt.Fprintf(&text, "  add %.1f, claim %.1f, complete %.1f, complete and claim %.1f",
			r.Allocations.Add, r.Allocations.Claim, r.Allocations.Complete, r.Allocations.CompleteAndClaim)
	}
	return text.String()
}

func (b *bench) measure(ctx context.Context, m measure, v version) (Run, error) {
	ctx, cancel := context.WithTimeout(ctx, runLimit)
	defer cancel()
	run, err := m.how(b, ctx, m, v)
	run.Measure, run.Version, run.WarmUp, run.Jobs = m.name, v, m.warmUp, m.jobs
	return run, err
}

// throughput adds all jobs, starts the workers, and takes the time from the end of the warm-up to
// the end of the last job.
func (b *bench) throughput(ctx context.Context, m measure, v version) (Run, error) {
	return b.timed(ctx, m, v)
}

// timed is throughput. The variables are for the workers, in the form NAME=value.
func (b *bench) timed(ctx context.Context, m measure, v version, variables ...string) (run Run, err error) {
	a, err := b.newArea(ctx)
	if err != nil {
		return run, err
	}
	defer a.close(ctx, &err)
	ids, err := a.fill(ctx, m.warmUp+m.jobs)
	if err != nil {
		return run, err
	}
	run.Slots = v.processes(m.slots)
	g, err := b.startWorkers(ctx, a.prefix, m.kind, v, run.Slots, variables...)
	if err != nil {
		return run, err
	}
	defer g.kill()
	if err := g.begin(); err != nil {
		return run, err
	}

	first, err := a.until(ctx, m.warmUp)
	if err != nil {
		return run, err
	}
	if run.Stored, err = a.look(ctx); err != nil {
		return run, err
	}
	before, err := a.usage(ctx, g)
	if err != nil {
		return run, err
	}
	last, err := a.until(ctx, len(ids))
	if err != nil {
		return run, err
	}
	after, err := a.usage(ctx, g)
	if err != nil {
		return run, err
	}
	run.Seconds = last.at.Sub(first.at).Seconds()
	run.JobsPerSecond = float64(last.ended-first.ended) / run.Seconds
	jobs := float64(after.ended - before.ended)
	run.WorkerMicroseconds = float64((after.workers - before.workers).Microseconds()) / jobs
	run.RedisMicroseconds = (after.redis - before.redis) * 1e6 / jobs
	run.ScriptMicroseconds = float64(after.scriptTime-before.scriptTime) / jobs
	run.Scripts = float64(after.scripts-before.scripts) / jobs
	run.loop(before, after, jobs)
	run.Busy, run.BesideRedis = busyShares(before, after, b.machine.BesideRedis)

	if run.Memory, err = g.memory(); err != nil {
		return run, err
	}
	report, err := g.stop()
	if err != nil {
		return run, err
	}
	result := ""
	if m.kind == work.Hash {
		result = `"` + work.HashOf(work.Block()) + `"`
	}
	return run, a.check(ctx, ids, result, report.Ran)
}

// loop notes what Redis counted about its loop between two moments, for each of so many jobs. This
// program sent commands of its own meanwhile. Each of them was one read, one write and at most one cycle
// for Redis, so that many are taken out.
func (r *Run) loop(before, after usage, jobs float64) {
	ours := after.asked - before.asked
	reads := after.loop.reads - before.loop.reads - ours
	r.Cycles = float64(after.loop.cycles-before.loop.cycles-ours) / jobs
	r.AwakeMicroseconds = float64(after.loop.awake-before.loop.awake) / jobs
	r.Reads = float64(reads) / jobs
	r.Writes = float64(after.loop.writes-before.loop.writes-ours) / jobs
	r.BytesIn = float64(after.loop.in-before.loop.in) / jobs
	r.BytesOut = float64(after.loop.out-before.loop.out) / jobs
	if reads > 0 {
		r.Together = float64(after.scripts-before.scripts) / float64(reads)
	}
}

// busyShares returns the part of the time between two moments for which each core was busy, and the
// mean of those in a list as Linux writes it, which is 0 for an empty list.
func busyShares(before, after usage, beside string) (shares map[int]float64, mean float64) {
	ticks := after.at.Sub(before.at).Seconds() * 100 // /proc/stat counts in hundredths of a second.
	shares = map[int]float64{}
	for core, busy := range after.busy {
		shares[core] = float64(busy-before.busy[core]) / ticks
	}
	listed, err := coreList(beside)
	if err != nil {
		return shares, 0
	}
	for core := range listed {
		mean += shares[core] / float64(len(listed))
	}
	return shares, mean
}

// waiting reads the memory of a worker that has had no job yet.
func (b *bench) waiting(ctx context.Context, m measure, v version) (Run, error) {
	return b.idle(ctx, m, v)
}

func (b *bench) idle(ctx context.Context, m measure, v version, variables ...string) (run Run, err error) {
	a, err := b.newArea(ctx)
	if err != nil {
		return run, err
	}
	defer a.close(ctx, &err)
	run.Slots = v.processes(m.slots)
	g, err := b.startWorkers(ctx, a.prefix, m.kind, v, run.Slots, variables...)
	if err != nil {
		return run, err
	}
	defer g.kill()
	if err := g.begin(); err != nil {
		return run, err
	}
	time.Sleep(settle)
	if run.Memory, err = g.memory(); err != nil {
		return run, err
	}
	report, err := g.stop()
	if err != nil {
		return run, err
	}
	return run, a.check(ctx, nil, "", report.Ran)
}

// start adds jobs one after the other to a queue whose worker waits for them, and gets from the
// worker how long each of them took to start.
func (b *bench) start(ctx context.Context, m measure, v version) (run Run, err error) {
	a, err := b.newArea(ctx)
	if err != nil {
		return run, err
	}
	defer a.close(ctx, &err)
	run.Slots = v.processes(m.slots)
	g, err := b.startWorkers(ctx, a.prefix, m.kind, v, run.Slots)
	if err != nil {
		return run, err
	}
	defer g.kill()
	if err := g.begin(); err != nil {
		return run, err
	}
	time.Sleep(time.Second)

	ids := make([]string, m.warmUp+m.jobs)
	began := time.Now()
	for i := range ids {
		// After a delay the next jobs follow at once, so that the rate stays the same.
		time.Sleep(time.Until(began.Add(time.Duration(i) * time.Second / perSecond)))
		now, err := work.Now()
		if err != nil {
			return run, err
		}
		job, err := newJob(now)
		if err != nil {
			return run, err
		}
		if err := a.store.Enqueue(ctx, job); err != nil {
			return run, err
		}
		ids[i] = job.ID
	}
	run.AddedPerSecond = float64(len(ids)) / time.Since(began).Seconds()
	if _, err := a.until(ctx, len(ids)); err != nil {
		return run, err
	}
	report, err := g.stop()
	if err != nil {
		return run, err
	}
	if len(report.Waits) != len(ids) {
		return run, fmt.Errorf("the worker noted %d starts of %d jobs", len(report.Waits), len(ids))
	}
	run.Waits = report.Waits[m.warmUp:]
	run.Median = float64(percentile(run.Waits, 50)) / 1e6
	run.P99 = float64(percentile(run.Waits, 99)) / 1e6
	return run, a.check(ctx, ids, "", report.Ran)
}

// allocations counts how often redisstore allocates memory for a job that is added, claimed and
// completed alone, and for one that is completed together with the claim of the next one. The jobs
// are made before, since that is not the work of the store.
func (b *bench) allocations(ctx context.Context, m measure, _ version) (run Run, err error) {
	a, err := b.newArea(ctx)
	if err != nil {
		return run, err
	}
	defer a.close(ctx, &err)
	count := func(n int) (counts Allocations, ids []string, err error) {
		jobs := make([]*exyron.Job, n)
		for i := range jobs {
			if jobs[i], err = newJob(0); err != nil {
				return counts, nil, err
			}
			ids = append(ids, jobs[i].ID)
		}
		claims := make([]exyron.Claim, 0, n)
		counts.Add, err = allocationsOf(n, func(i int) error { return a.store.Enqueue(ctx, jobs[i]) })
		if err != nil {
			return counts, nil, err
		}
		counts.Claim, err = allocationsOf(n, func(int) error {
			claimed, err := a.store.Claim(ctx, work.Name, 1)
			claims = append(claims, claimed...)
			return err
		})
		if err != nil {
			return counts, nil, err
		}
		if len(claims) != n {
			return counts, nil, fmt.Errorf("%d of %d jobs were claimed", len(claims), n)
		}
		counts.Complete, err = allocationsOf(n, func(i int) error { return a.store.Complete(ctx, claims[i], nil) })
		if err != nil {
			return counts, nil, err
		}
		chained, err := a.chain(ctx, n, &counts)
		return counts, append(ids, chained...), err
	}
	_, warm, err := count(m.warmUp)
	if err != nil {
		return run, err
	}
	counts, ids, err := count(m.jobs)
	if err != nil {
		return run, err
	}
	run.Allocations = &counts
	ids = slices.Concat(warm, ids)
	return run, a.check(ctx, ids, "", int64(len(ids)))
}

// chain counts the allocations of the calls that complete a job and claim the next one. It returns the
// ids of the jobs, one more than n.
func (a *area) chain(ctx context.Context, n int, counts *Allocations) ([]string, error) {
	ids, err := a.fill(ctx, n+1)
	if err != nil {
		return nil, err
	}
	claims, err := a.store.Claim(ctx, work.Name, 1)
	if err != nil {
		return nil, err
	}
	if len(claims) != 1 {
		return nil, fmt.Errorf("%d jobs were claimed and not 1", len(claims))
	}
	claim := &claims[0]
	counts.CompleteAndClaim, err = allocationsOf(n, func(i int) error {
		next, err := a.store.CompleteAndClaim(ctx, *claim, nil, work.Name)
		if err == nil && next == nil {
			err = fmt.Errorf("no job came with the completion of number %d", i+1)
		}
		claim = next
		return err
	})
	if err != nil {
		return nil, err
	}
	return ids, a.store.Complete(ctx, *claim, nil)
}

// allocationsOf returns how many allocations the program makes for each call of f.
func allocationsOf(n int, f func(i int) error) (float64, error) {
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	for i := range n {
		if err := f(i); err != nil {
			return 0, err
		}
	}
	runtime.ReadMemStats(&after)
	return float64(after.Mallocs-before.Mallocs) / float64(n), nil
}

// profile runs the Go version once more for each measurement and writes profiles, which say where
// the time and the memory go. A profile costs time itself, so nothing here is a result.
func (b *bench) profile(ctx context.Context, folder string) error {
	folder, err := filepath.Abs(folder)
	if err != nil {
		return err
	}
	for _, m := range measures() {
		file := filepath.Join(folder, strings.ReplaceAll(m.name, " ", "-"))
		cpu, heap := "BENCH_CPU_PROFILE="+file+".cpu", "BENCH_HEAP_PROFILE="+file+".heap"
		var err error
		switch m.name {
		case allocations:
			err = b.profileAllocations(ctx, m, file+".allocs")
		case waiting:
			_, err = b.idle(ctx, m, inGo, heap)
		case nothing100:
			if _, err = b.timed(ctx, m, inGo, cpu); err == nil {
				_, err = b.timed(ctx, m, inGo, heap)
			}
		case start: // It has little to do. What takes time is waiting.
		default:
			_, err = b.timed(ctx, m, inGo, cpu)
		}
		if err != nil {
			return fmt.Errorf("profile of %s: %w", m.name, err)
		}
	}
	return nil
}

func (b *bench) profileAllocations(ctx context.Context, m measure, name string) error {
	// The rate has to stay until the profile is written, which scales the counts by it.
	defer func(usual int) { runtime.MemProfileRate = usual }(runtime.MemProfileRate)
	runtime.MemProfileRate = 1
	if _, err := b.allocations(ctx, m, inGo); err != nil {
		return err
	}
	file, err := os.Create(name) //nolint:gosec // in the folder that the user names
	if err != nil {
		return err
	}
	defer func() { _ = file.Close() }()
	runtime.GC() // The profile has what happened up to the last collection.
	return pprof.Lookup("allocs").WriteTo(file, 0)
}

func newJob(at int64) (*exyron.Job, error) {
	return exyron.NewTask[work.Payload, any](work.Name).NewJob(work.Payload{To: "ada@example.com", At: at})
}
