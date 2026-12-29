package main

import (
	"maps"
	"math"
	"os"
	"os/exec"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestMedian(t *testing.T) {
	for _, c := range []struct {
		values []float64
		want   float64
	}{
		{[]float64{7}, 7},
		{[]float64{9, 1, 5}, 5},
		{[]float64{10, 9, 1, 2}, 5.5},
	} {
		before := slices.Clone(c.values)
		if got := median(c.values); got != c.want {
			t.Errorf("median(%v) = %v, want %v", c.values, got, c.want)
		}
		if !slices.Equal(c.values, before) {
			t.Errorf("median changed %v to %v", before, c.values)
		}
	}
	if got, want := spreadOf([]float64{3, 1, 2}), (spread{2, 1, 3}); got != want {
		t.Errorf("spreadOf returned %v, want %v", got, want)
	}
}

func TestPercentile(t *testing.T) {
	var hundred []int64
	for i := range int64(100) {
		hundred = append(hundred, 100-i)
	}
	for _, c := range []struct {
		values []int64
		p      int
		want   int64
	}{
		{hundred, 50, 50},
		{hundred, 99, 99},
		{hundred, 100, 100},
		{[]int64{4, 8}, 50, 4},
		{[]int64{4, 8}, 99, 8},
		{[]int64{4}, 1, 4},
	} {
		if got := percentile(c.values, c.p); got != c.want {
			t.Errorf("percentile %d of %d values = %d, want %d", c.p, len(c.values), got, c.want)
		}
	}
}

func TestShareAndTurns(t *testing.T) {
	if got, want := share(10, 4), []int{3, 3, 2, 2}; !slices.Equal(got, want) {
		t.Errorf("share(10, 4) = %v, want %v", got, want)
	}
	all := []version{inGo, inNode, inNodes}
	for round, want := range [][]version{{inGo, inNode, inNodes}, {inNode, inNodes, inGo}, {inNodes, inGo, inNode}, {inGo, inNode, inNodes}} {
		if got := inTurn(all, round); !slices.Equal(got, want) {
			t.Errorf("round %d has the order %v, want %v", round, got, want)
		}
	}
}

func TestCheckAddress(t *testing.T) {
	for _, address := range []string{
		"", "localhost:6390", "redis://localhost", "redis://localhost:6379", "redis://10.1.2.3:6379/2",
		"redis://user:secret@example.com:6379", "redis://[::1]:6379", "redis://localhost:5432",
	} {
		if checkAddress(address) == nil {
			t.Errorf("%q is not refused", address)
		}
	}
	if err := checkAddress("redis://127.0.0.1:6390"); err != nil {
		t.Error(err)
	}
}

func TestParseMemory(t *testing.T) {
	const (
		status = "Name:\tgoworker\nVmPeak:\t 1240000 kB\nVmHWM:\t   14000 kB\nVmRSS:\t   12000 kB\n" +
			"RssAnon:\t    7000 kB\nRssFile:\t    5000 kB\nRssShmem:\t       0 kB\n"
		rollup = "00400000-7ffc0000 ---p 00000000 00:00 0    [rollup]\nRss:   12000 kB\nPss:   11000 kB\nPss_Anon:   7000 kB\n"
	)
	got, err := parseMemory(status, rollup)
	want := Memory{Resident: 12000 << 10, Highest: 14000 << 10, Private: 7000 << 10, FromFile: 5000 << 10, Proportional: 11000 << 10}
	if err != nil || got != want {
		t.Errorf("parseMemory returned %+v and %v, want %+v", got, err, want)
	}
	if _, err := parseMemory(strings.Replace(status, "VmHWM", "VmOther", 1), rollup); err == nil {
		t.Error("a missing number is no error")
	}
	if _, err := parseMemory(status, ""); err == nil {
		t.Error("an empty file is no error")
	}
}

func TestParseProcessorTime(t *testing.T) {
	const stat = "4242 (a (strange) name) S 1 4242 4242 0 -1 4194560 900 0 0 0 150 50 0 0 20 0 9 0 12345 1240000000 3000"
	if got, err := parseProcessorTime(stat); err != nil || got != 2*time.Second {
		t.Errorf("parseProcessorTime returned %v and %v, want 2s", got, err)
	}
	if _, err := parseProcessorTime(""); err == nil {
		t.Error("an empty file is no error")
	}
}

// What the parsers expect is what this system writes. The program is one that holds a known amount.
func TestReadProcess(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("skipped: only Linux has /proc")
	}
	self, err := os.FindProcess(os.Getpid())
	if err != nil {
		t.Fatal(err)
	}
	g := &group{members: []*process{{cmd: &exec.Cmd{Process: self}}}}
	read := func() Memory {
		t.Helper()
		list, err := g.memory()
		if err != nil {
			t.Fatal(err)
		}
		return list[0]
	}
	before := read()
	const size = 64 << 20
	block := make([]byte, size)
	for i := range block {
		block[i] = byte(i)
	}
	after := read()
	runtime.KeepAlive(block)
	if grown := after.Resident - before.Resident; grown < size*9/10 {
		t.Errorf("the memory grew by %d bytes after %d were used", grown, size)
	}
	if after.Highest < after.Resident || after.Proportional <= 0 || after.Private <= 0 || after.FromFile <= 0 {
		t.Errorf("these numbers do not fit together: %+v", after)
	}

	status, err := g.members[0].read("status")
	if err != nil {
		t.Fatal(err)
	}
	if cores, err := coreList(valueOf(status, coresAllowed)); err != nil || len(cores) != runtime.NumCPU() {
		t.Errorf("the cores of this process are %v, with the error %v, and Go counts %d", cores, err, runtime.NumCPU())
	}

	busy, err := busyTime()
	if err != nil || len(busy) < runtime.NumCPU() {
		t.Errorf("busyTime returned %v and %v, with %d cores for this program", busy, err, runtime.NumCPU())
	}
	threads, err := threadsOf(0)
	if err != nil {
		t.Fatal(err)
	}
	if list, err := coreList(threads); err != nil || !list[0] {
		t.Errorf("the threads of the core 0 are %q, read as %v with the error %v", threads, list, err)
	}

	for end := time.Now().Add(10 * time.Second); ; {
		spent, err := g.processorTime()
		if err != nil {
			t.Fatal(err)
		}
		if spent > 0 {
			break
		}
		if time.Now().After(end) {
			t.Fatal("the processor time stays at 0")
		}
	}
}

func TestCores(t *testing.T) {
	for text, want := range map[string][]int{
		"0":       {0},
		"0-2":     {0, 1, 2},
		"3,0-1":   {0, 1, 3},
		"1,3,5-6": {1, 3, 5, 6},
	} {
		got, err := coreList(text)
		if err != nil || !slices.Equal(slices.Sorted(maps.Keys(got)), want) {
			t.Errorf("coreList(%q) returned %v and %v, want %v", text, got, err, want)
		}
	}
	for _, text := range []string{"", "a", "2-1", "1-", "-1", "0,,1", "0-99999999"} {
		if got, err := coreList(text); err == nil {
			t.Errorf("coreList(%q) returned %v and no error", text, got)
		}
	}

	for _, c := range []struct {
		ours, theirs string
		apart        bool
		want         string
	}{
		{"0-2", "3", true, "4 cores, of which the workers and this program may use 3 (0-2), and Redis has others for itself (3)"},
		{"0-3", "0-3", false, "4 cores, of which the workers and this program may use 4 (0-3), which Redis shares with them (0-3)"},
		{"0-2", "2-3", false, "4 cores, of which the workers and this program may use 3 (0-2), which Redis shares with them (2-3)"},
		{"0-3", "", false, "4 cores, of which the workers and this program may use 4 (0-3); Redis is not a process of this machine"},
	} {
		ours, err := coreList(c.ours)
		if err != nil {
			t.Fatal(err)
		}
		m := Machine{Cores: 4, OurCores: c.ours, WorkerCores: len(ours), RedisCores: c.theirs}
		if got := m.apart(); got != c.apart {
			t.Errorf("with the cores %q and %q for Redis, apart is %v", c.ours, c.theirs, got)
		}
		if got := m.cores(); got != c.want {
			t.Errorf("the cores %q and %q for Redis are described as %q, want %q", c.ours, c.theirs, got, c.want)
		}
		// Without threads beside it, Redis is alone on cores that are apart.
		if err := m.separate(); (err == nil) != c.apart {
			t.Errorf("with the cores %q and %q for Redis, separate returned %v", c.ours, c.theirs, err)
		}
	}

	// Two cores of the processor with two threads each, numbered in both ways that occur.
	inPairs := func(core int) (string, error) { return []string{"0-1", "0-1", "2-3", "2-3"}[core], nil }
	crossed := func(core int) (string, error) { return []string{"0,2", "1,3", "0,2", "1,3"}[core], nil }
	single := func(core int) (string, error) { return strconv.Itoa(core), nil }
	for _, c := range []struct {
		name         string
		read         func(int) (string, error)
		ours, theirs string
		beside       string
		alone        bool
		want         string
	}{
		{"a thread beside is ours", inPairs, "0-2", "3", "2", false, "4 cores, of which the workers and this program may use 3 (0-2), " +
			"and Redis has others for itself (3), whose other threads they may use (2)"},
		{"a thread beside is idle", inPairs, "0-1", "3", "2", true, "4 cores, of which the workers and this program may use 2 (0-1), " +
			"and Redis has others for itself (3), whose other threads they may not use (2)"},
		{"numbered across", crossed, "0,2", "3", "1", true, "4 cores, of which the workers and this program may use 2 (0,2), " +
			"and Redis has others for itself (3), whose other threads they may not use (1)"},
		{"numbered across, and ours", crossed, "0-2", "3", "1", false, "4 cores, of which the workers and this program may use 3 (0-2), " +
			"and Redis has others for itself (3), whose other threads they may use (1)"},
		{"a whole core", inPairs, "0-1", "2-3", "", true, "4 cores, of which the workers and this program may use 2 (0-1), " +
			"and Redis has others for itself (2-3)"},
		{"no threads", single, "0-2", "3", "", true, "4 cores, of which the workers and this program may use 3 (0-2), " +
			"and Redis has others for itself (3)"},
		{"shared", inPairs, "0-3", "3", "2", false, "4 cores, of which the workers and this program may use 4 (0-3), " +
			"which Redis shares with them (3)"},
	} {
		ours, err := coreList(c.ours)
		if err != nil {
			t.Fatal(err)
		}
		theirs, err := coreList(c.theirs)
		if err != nil {
			t.Fatal(err)
		}
		beside, err := threadsBeside(theirs, c.read)
		if got := listOf(beside); err != nil || got != c.beside {
			t.Errorf("%s: the threads beside %q are %q, with the error %v, want %q", c.name, c.theirs, got, err, c.beside)
		}
		m := Machine{Cores: 4, OurCores: c.ours, WorkerCores: len(ours), RedisCores: c.theirs, BesideRedis: listOf(beside)}
		if got := m.alone(); got != c.alone {
			t.Errorf("%s: alone is %v", c.name, got)
		}
		if err := m.separate(); (err == nil) != c.alone {
			t.Errorf("%s: separate returned %v", c.name, err)
		}
		if got := m.cores(); got != c.want {
			t.Errorf("%s: described as %q, want %q", c.name, got, c.want)
		}
	}
	if _, err := threadsBeside(map[int]bool{1: true}, func(int) (string, error) { return "", os.ErrNotExist }); err == nil {
		t.Error("a core without a file is no error")
	}
	if _, err := threadsBeside(map[int]bool{1: true}, func(int) (string, error) { return "some", nil }); err == nil {
		t.Error("a file that is no list is no error")
	}

	const processors = "processor\t: 0\nmodel name\t: Some Processor\n\nprocessor\t: 1\nmodel name\t: Some Processor\n"
	if got := countOf(processors, "processor"); got != 2 {
		t.Errorf("countOf found %d processors, want 2", got)
	}
}

func TestParseUsage(t *testing.T) {
	const info = "# CPU\r\nused_cpu_sys:1.500000\r\nused_cpu_user:2.250000\r\nused_cpu_sys_children:9.0\r\n\r\n" +
		"# Commandstats\r\ncmdstat_get:calls=3,usec=5\r\ncmdstat_evalsha:calls=1234,usec=5678,usec_per_call=4.60\r\n"
	seconds, scripts, scriptTime, err := parseUsage(info)
	if err != nil || seconds != 3.75 || scripts != 1234 || scriptTime != 5678 {
		t.Errorf("parseUsage returned %v, %v, %v and %v, want 3.75, 1234, 5678 and no error", seconds, scripts, scriptTime, err)
	}
	for name, spoiled := range map[string]string{
		"no scripts":       "used_cpu_sys:1\r\nused_cpu_user:2\r\n",
		"no time":          strings.Replace(info, "usec=5678,", "", 1),
		"no count":         strings.Replace(info, "calls=1234,", "", 1),
		"a time in words":  strings.Replace(info, "usec=5678", "usec=long", 1),
		"no time of Redis": strings.Replace(info, "used_cpu_user", "used_cpu_other", 1),
	} {
		if _, _, _, err := parseUsage(spoiled); err == nil {
			t.Errorf("%s: there is no error", name)
		}
	}
}

func TestReads(t *testing.T) {
	const info = "# Stats\r\ntotal_connections_received:7\r\ntotal_reads_processed:300\r\ntotal_writes_processed:280\r\n"
	if got, err := parseReads(info); err != nil || got != 300 {
		t.Errorf("parseReads returned %v and %v, want 300 and no error", got, err)
	}
	for name, spoiled := range map[string]string{
		"no reads":       strings.Replace(info, "total_reads_processed", "total_reads_other", 1),
		"reads in words": strings.Replace(info, "processed:300", "processed:many", 1),
	} {
		if got, err := parseReads(spoiled); err == nil {
			t.Errorf("%s: parseReads returned %v and no error", name, got)
		}
	}

	// 1,000 calls of a script. Redis read 260 times, and 10 of those were commands of this program.
	before := usage{asked: 5, scripts: 100, reads: 60}
	if got := callsInARead(before, usage{asked: 15, scripts: 1100, reads: 320}); got != 4 {
		t.Errorf("callsInARead returned %v, want 4", got)
	}
	if got := callsInARead(before, usage{asked: 15, scripts: 1100, reads: 70}); got != 0 {
		t.Errorf("callsInARead returned %v without a read for the workers, want 0", got)
	}
}

func TestBusyTime(t *testing.T) {
	const stat = "cpu  900 0 300 5000 20 0 12 0 0 0\ncpu0 500 10 200 2000 20 5 7 9 0 0\ncpu1 400 0 100 3000 0 0 0 0 0 0\n" +
		"intr 12345 0 0\nctxt 999\nbtime 1700000000\n"
	got, err := parseBusyTime(stat)
	if want := map[int]int64{0: 722, 1: 500}; err != nil || !maps.Equal(got, want) {
		t.Errorf("parseBusyTime returned %v and %v, want %v", got, err, want)
	}
	for name, spoiled := range map[string]string{
		"no cores":      "cpu  900 0 300 5000 20 0 12 0 0 0\nintr 1\n",
		"too few times": "cpu0 500 10 200 2000\n",
		"a word":        strings.Replace(stat, "cpu1 400", "cpu1 many", 1),
		"another name":  strings.Replace(stat, "cpu1 ", "cpux ", 1),
	} {
		if got, err := parseBusyTime(spoiled); err == nil {
			t.Errorf("%s: parseBusyTime returned %v and no error", name, got)
		}
	}

	// Two seconds, in which the core 2 was busy for one and the core 3 all the time.
	start := time.Unix(1_700_000_000, 0)
	before := usage{at: start, busy: map[int]int64{0: 10, 1: 10, 2: 10, 3: 10}}
	after := usage{at: start.Add(2 * time.Second), busy: map[int]int64{0: 10, 1: 60, 2: 110, 3: 210}}
	for cores, want := range map[string]float64{"0": 0, "2": 0.5, "3": 1, "1-2": 0.375, "": 0} {
		if got := busyShare(before, after, cores); got != want {
			t.Errorf("the cores %q were busy for %v of the time, want %v", cores, got, want)
		}
	}
}

func TestJudges(t *testing.T) {
	for _, c := range []struct {
		name string
		got  string
		want string
	}{
		{"above Node", atLeastNode(nil, []float64{1.1, 0.9, 1.2}, 4), "met"},
		{"below Node, sometimes", atLeastNode(nil, []float64{0.9, 0.95, 1.2}, 4), "within the noise: below Node in 2 of 3 rounds"},
		{"below Node", atLeastNode(nil, []float64{0.9, 0.95, 0.99}, 4), "missed"},
		{"slower to start", atMostNode(nil, []float64{1.1, 1.2, 1.3}, 4), "missed"},
		{"sooner to start", atMostNode(nil, []float64{0.7, 0.8, 1.3}, 4), "met"},
		{"too few cores", threeTimes(nil, []float64{3.5}, 4), "cannot be answered with 4 cores for the workers"},
		{"three times", threeTimes(nil, []float64{3.5}, 8), "met"},
		{"not three times", threeTimes(nil, []float64{2.9}, 8), "missed"},
		{"small", smallMemory([]float64{19}, []float64{0.3}, 4), "met"},
		{"small, but Node is too", smallMemory([]float64{19}, []float64{0.4}, 4), "missed: not under a third"},
		{"large", smallMemory([]float64{21}, []float64{0.3}, 4), "missed: not under 20 MB"},
		{"few", fewAllocations([]float64{45}, nil, 4), "met"},
		{"many", fewAllocations([]float64{45.1}, nil, 4), "missed"},
	} {
		if c.got != c.want {
			t.Errorf("%s: %q, want %q", c.name, c.got, c.want)
		}
	}
}

// complete returns results in which nothing is missing. Something else ran beside Redis in one run.
func complete() Results {
	r := Results{Machine: Machine{Cores: 4, OurCores: "0-1", WorkerCores: 2, RedisCores: "3", BesideRedis: "2"}}
	for i := range rounds {
		round := Round{Load: "0.50 0.40 0.30 1/200 4242"}
		for _, m := range measures() {
			for _, v := range inTurn(m.versions, i) {
				beside := 0.02
				if i == 1 && m.name == nothing100 && v == inGo {
					beside = 0.3
				}
				round.Runs = append(round.Runs, Run{
					Measure: m.name, Version: v, JobsPerSecond: 1000, WorkerMicroseconds: 20, RedisMicroseconds: 10,
					ScriptMicroseconds: 6, Scripts: 1, Together: 4, BesideRedis: beside,
					Memory: []Memory{{Resident: 10e6, Highest: 12e6}}, Median: 0.2, P99: 0.9,
					Allocations: &Allocations{Add: 20, Claim: 10, Complete: 10, CompleteAndClaim: 15},
				})
			}
		}
		r.Rounds = append(r.Rounds, round)
	}
	return r
}

func TestTable(t *testing.T) {
	table, err := complete().table()
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"| Jobs a second, doing nothing, 1 at once | 1000 (1000 to 1000) | 1000 (1000 to 1000) | 1.00 (1.00 to 1.00) | not below Node | met |",
		"| Allocations for each job in the store | 40.0 (40.0 to 40.0) |  |  | 45 or fewer | met |",
		"| The same, completed with the claim of the next job | 35.0 (35.0 to 35.0) |  |  |  |  |",
		"| Measure | Version | Worker | Redis | Inside the scripts | Calls | Calls in a read |",
		"| hash at 10 | Node, a process for each core | 20.0 (20.0 to 20.0) | 10.0 (10.0 to 10.0) | 6.0 (6.0 to 6.0) | " +
			"1.00 (1.00 to 1.00) | 4.00 (4.00 to 4.00) |",
		"| cannot be answered with 2 cores for the workers |",
		"- 4 cores, of which the workers and this program may use 2 (0-1), and Redis has others for itself (3), " +
			"whose other threads they may not use (2)\n" +
			"- the threads beside Redis (2) were busy for 2.0% of the time in the median of the runs, " +
			"and for 30.0% at most, in nothing at 100 with Go in round 2\n",
	} {
		if !strings.Contains(table, want) {
			t.Errorf("the table lacks %q:\n%s", want, table)
		}
	}

	// A machine whose cores have one thread each has nothing beside Redis to tell of.
	plain := complete()
	plain.Machine.BesideRedis = ""
	if table, err = plain.table(); err != nil || strings.Contains(table, "beside Redis") {
		t.Errorf("without threads beside Redis the table is this, with the error %v:\n%s", err, table)
	}
}

func TestMissingValues(t *testing.T) {
	for name, spoil := range map[string]func(r *Results){
		"no rounds":      func(r *Results) { r.Rounds = nil },
		"a run is gone":  func(r *Results) { r.Rounds[2].Runs = r.Rounds[2].Runs[1:] },
		"a run is twice": func(r *Results) { r.Rounds[2].Runs = append(r.Rounds[2].Runs, r.Rounds[2].Runs[0]) },
		"a zero":         func(r *Results) { r.Rounds[4].Runs[0].JobsPerSecond = 0 },
		"no reads":       func(r *Results) { r.Rounds[3].Runs[0].Together = 0 },
		"no number":      func(r *Results) { r.Rounds[4].Runs[0].JobsPerSecond = math.NaN() },
		"no allocations": func(r *Results) { r.Rounds[1].Runs[len(r.Rounds[1].Runs)-1].Allocations = nil },
	} {
		r := complete()
		spoil(&r)
		if _, err := r.table(); err == nil {
			t.Errorf("%s: there is no error", name)
		}
	}
}
