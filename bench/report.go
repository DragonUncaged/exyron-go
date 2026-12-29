package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// Results is what results.json holds: every single value, and what it was measured on.
type Results struct {
	Began   time.Time `json:"began"`
	Seconds float64   `json:"seconds"`
	Machine Machine   `json:"machine"`
	Rounds  []Round   `json:"rounds"`
}

// Round is one of the rounds. Its runs are in the order in which they were made.
type Round struct {
	Load string `json:"load"` // of the machine before the round, as in /proc/loadavg
	Runs []Run  `json:"runs"`
}

// The targets, which were set before anything was measured.
const (
	hashTarget       = 3.0 // times Node
	hashCores        = 8   // that the workers need for it
	memoryTarget     = 20.0
	memoryShare      = 1.0 / 3 // of Node
	allocationTarget = 45.0
)

// row is a line of the table: a number of the Go version, and the same one of the version beside it.
type row struct {
	title   string
	measure string
	of      func(Run) float64
	format  string
	against version // or empty
	target  string
	judge   func(values, ratios []float64, cores int) string // nil if there is no target; cores are those of the workers
}

func speed(r Run) float64         { return r.JobsPerSecond }
func memoryNow(r Run) float64     { return sum(r.Memory, Memory.now) }
func memoryHighest(r Run) float64 { return sum(r.Memory, Memory.highest) }

func allocationsIn(r Run) float64 {
	if r.Allocations == nil {
		return 0
	}
	return r.Allocations.total()
}

func chainedAllocationsIn(r Run) float64 {
	if r.Allocations == nil {
		return 0
	}
	return r.Allocations.chained()
}

func rows() []row {
	const (
		notBelow = "not below Node"
		small    = "under 20 MB and a third of Node"
	)
	return []row{
		{"Jobs a second, doing nothing, 1 at once", nothing1, speed, "%.0f", inNode, notBelow, atLeastNode},
		{"Jobs a second, doing nothing, 10 at once", nothing10, speed, "%.0f", inNode, notBelow, atLeastNode},
		{"Jobs a second, doing nothing, 100 at once", nothing100, speed, "%.0f", inNode, notBelow, atLeastNode},
		{"Jobs a second, hashing 1 MB, 10 at once", hash10, speed, "%.0f", inNode, "3 times Node, on 8 cores", threeTimes},
		{"The same, one Node process for each core", hash10, speed, "%.0f", inNodes, "", nil},
		{"Memory in MB, waiting for jobs", waiting, memoryNow, "%.1f", inNode, small, smallMemory},
		{"Highest memory in MB, doing nothing, 100 at once", nothing100, memoryHighest, "%.1f", inNode, small, smallMemory},
		{"Highest memory in MB, hashing, 10 at once", hash10, memoryHighest, "%.1f", inNode, "", nil},
		{"The same, one Node process for each core, added up", hash10, memoryHighest, "%.1f", inNodes, "", nil},
		{"Milliseconds from adding to start, median", start, func(r Run) float64 { return r.Median }, "%.3f", inNode, "", nil},
		{"Milliseconds from adding to start, 99th percentile", start, func(r Run) float64 { return r.P99 }, "%.3f", inNode, "not above Node", atMostNode},
		{"Allocations for each job in the store", allocations, allocationsIn, "%.1f", "", "45 or fewer", fewAllocations},
		{"The same, completed with the claim of the next job", allocations, chainedAllocationsIn, "%.1f", "", "", nil},
	}
}

func atLeastNode(_, ratios []float64, _ int) string {
	return compared(ratios, "below", func(ratio float64) bool { return ratio < 1 })
}

func atMostNode(_, ratios []float64, _ int) string {
	return compared(ratios, "above", func(ratio float64) bool { return ratio > 1 })
}

// compared says whether a target that is Node itself was met. If the median misses it and the rounds
// do not agree, the difference is within the noise.
func compared(ratios []float64, side string, misses func(ratio float64) bool) string {
	missed := 0
	for _, ratio := range ratios {
		if misses(ratio) {
			missed++
		}
	}
	switch {
	case !misses(median(ratios)):
		return "met"
	case missed < len(ratios):
		return fmt.Sprintf("within the noise: %s Node in %d of %d rounds", side, missed, len(ratios))
	default:
		return "missed"
	}
}

func threeTimes(_, ratios []float64, cores int) string {
	if cores < hashCores {
		return fmt.Sprintf("cannot be answered with %d cores for the workers", cores)
	}
	if median(ratios) < hashTarget {
		return "missed"
	}
	return "met"
}

func smallMemory(values, ratios []float64, _ int) string {
	var missed []string
	if median(values) >= memoryTarget {
		missed = append(missed, "not under 20 MB")
	}
	if median(ratios) >= memoryShare {
		missed = append(missed, "not under a third")
	}
	if len(missed) > 0 {
		return "missed: " + strings.Join(missed, ", ")
	}
	return "met"
}

func fewAllocations(values, _ []float64, _ int) string {
	if median(values) > allocationTarget {
		return "missed"
	}
	return "met"
}

// values returns a number of each round for a version, and an error if one of them is missing.
func (r Results) values(measure string, v version, of func(Run) float64) ([]float64, error) {
	var list []float64
	for i, round := range r.Rounds {
		found := 0
		for _, run := range round.Runs {
			if run.Measure != measure || run.Version != v {
				continue
			}
			found++
			value := of(run)
			if value <= 0 || math.IsNaN(value) || math.IsInf(value, 0) {
				return nil, fmt.Errorf("round %d has the value %v for %s with %s", i+1, value, measure, v)
			}
			list = append(list, value)
		}
		if found != 1 {
			return nil, fmt.Errorf("round %d has %d values for %s with %s", i+1, found, measure, v)
		}
	}
	if len(list) == 0 {
		return nil, errors.New("there are no rounds")
	}
	return list, nil
}

// table returns the results as Markdown.
func (r Results) table() (string, error) {
	var text strings.Builder
	text.WriteString("| Measure | Go | Node | Go to Node | Target | Result |\n|---|---|---|---|---|---|\n")
	for _, w := range rows() {
		values, err := r.values(w.measure, inGo, w.of)
		if err != nil {
			return "", err
		}
		other, against, target, result := "", "", w.target, ""
		var ratios []float64
		if w.against != "" {
			others, err := r.values(w.measure, w.against, w.of)
			if err != nil {
				return "", err
			}
			for i := range values {
				ratios = append(ratios, values[i]/others[i])
			}
			other, against = show(others, w.format), show(ratios, "%.2f")
		}
		if w.judge != nil {
			result = w.judge(values, ratios, r.Machine.WorkerCores)
		}
		fmt.Fprintf(&text, "| %s | %s | %s | %s | %s | %s |\n", w.title, show(values, w.format), other, against, target, result)
	}

	text.WriteString("\nWhat each job cost: microseconds of processor time of the worker and of Redis, how many of " +
		"those of Redis passed inside the scripts, as Redis counts them, calls of a script, and how many of those calls " +
		"Redis found in one read from a connection.\n\n" +
		"| Measure | Version | Worker | Redis | Inside the scripts | Calls | Calls in a read |\n|---|---|---|---|---|---|---|\n")
	for _, m := range measures() {
		if !counted(m.name) {
			continue
		}
		for _, v := range m.versions {
			line := "| " + m.name + " | " + v.title() + " |"
			for _, cost := range []struct {
				of     func(Run) float64
				format string
			}{
				{func(run Run) float64 { return run.WorkerMicroseconds }, "%.1f"},
				{func(run Run) float64 { return run.RedisMicroseconds }, "%.1f"},
				{func(run Run) float64 { return run.ScriptMicroseconds }, "%.1f"},
				{func(run Run) float64 { return run.Scripts }, "%.2f"},
				{func(run Run) float64 { return run.Together }, "%.2f"},
			} {
				values, err := r.values(m.name, v, cost.of)
				if err != nil {
					return "", err
				}
				line += " " + show(values, cost.format) + " |"
			}
			text.WriteString(line + "\n")
		}
	}

	fmt.Fprintf(&text, "\nEach cell has the median of %d rounds, and the lowest and the highest. "+
		"\"Go to Node\" is worked out for each round by itself.\n\n", len(r.Rounds))
	m := r.Machine
	fmt.Fprintf(&text, "- %s, %s, Linux %s\n", r.Began.Format("2 January 2006, 15:04 UTC"), m.Processor, m.Kernel)
	fmt.Fprintf(&text, "- %s\n%s", m.cores(), r.beside())
	fmt.Fprintf(&text, "- %s, Node %s, Redis %s\n", m.Go, strings.TrimPrefix(m.Node, "v"), m.Redis)
	fmt.Fprintf(&text, "- exyron-go %s, Node version of Exyron %s\n", m.GoCommit, m.NodeCommit)
	var loads []string
	for _, round := range r.Rounds {
		// The first of the numbers is the mean of the last minute.
		load, _, _ := strings.Cut(round.Load, " ")
		loads = append(loads, load)
	}
	fmt.Fprintf(&text, "- load before each round: %s\n- %.0f minutes in all\n", strings.Join(loads, ", "), r.Seconds/60)
	return text.String(), nil
}

// counted reports whether a measurement counts jobs a second, and what each of them cost.
func counted(measure string) bool {
	return measure == nothing1 || measure == nothing10 || measure == nothing100 || measure == hash10
}

// beside returns a line that says how busy the threads beside Redis were while jobs were counted, or
// nothing if Redis has none beside it. They slow Redis down with whatever runs on them, be it a worker
// or another program of the machine.
func (r Results) beside() string {
	if r.Machine.BesideRedis == "" {
		return ""
	}
	var shares []float64
	highest, where := 0.0, ""
	for i, round := range r.Rounds {
		for _, run := range round.Runs {
			if !counted(run.Measure) {
				continue
			}
			shares = append(shares, run.BesideRedis)
			if where == "" || run.BesideRedis > highest {
				highest = run.BesideRedis
				where = fmt.Sprintf("%s with %s in round %d", run.Measure, run.Version.title(), i+1)
			}
		}
	}
	if len(shares) == 0 {
		return ""
	}
	return fmt.Sprintf("- the threads beside Redis (%s) were busy for %.1f%% of the time in the median of the runs, "+
		"and for %.1f%% at most, in %s\n", r.Machine.BesideRedis, 100*median(shares), 100*highest, where)
}

// title names a version in the table.
func (v version) title() string {
	switch v {
	case inGo:
		return "Go"
	case inNode:
		return "Node"
	case inNodes:
		return "Node, a process for each core"
	}
	return string(v)
}

func show(values []float64, format string) string {
	s := spreadOf(values)
	return fmt.Sprintf(format+" ("+format+" to "+format+")", s.median, s.lowest, s.highest)
}

// write writes the table for people and every value for programs. It writes the values first, so
// that they are there to look at if one is missing for the table.
func (r Results) write(folder string) error {
	data, err := json.Marshal(r)
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(folder, "results.json"), append(data, '\n'), 0o600); err != nil {
		return err
	}
	table, err := r.table()
	if err != nil {
		return err
	}
	fmt.Print("\n" + table)
	return os.WriteFile(filepath.Join(folder, "table.md"), []byte(table), 0o600)
}
