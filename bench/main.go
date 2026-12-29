// Command bench measures the Go and the Node version of Exyron in the same way: it adds the jobs,
// starts a worker of either version as a process of its own, and watches both from outside. README.md
// says what is measured and how to run it.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"runtime"
	"slices"
	"time"
)

const (
	addressVariable = "EXYRON_REDIS_URL"
	nodeVariable    = "EXYRON_NODE_PROJECT"

	rounds = 5
)

func main() {
	results := flag.String("results", "", "folder for table.md and results.json")
	profiles := flag.String("profiles", "", "folder for profiles of the Go version, which are taken instead of measuring")
	apart := flag.Bool("separate", false, "stop unless Redis has cores that this program and the workers may not use, "+
		"and they may not use the other threads of those cores of the processor either")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	err := run(ctx, *results, *profiles, *apart)
	stop()
	if err != nil {
		fmt.Fprintln(os.Stderr, "bench:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, results, profiles string, apart bool) (err error) {
	if (results == "") == (profiles == "") {
		return errors.New("give either -results or -profiles, with a folder")
	}
	folder := results + profiles
	if err := os.MkdirAll(folder, 0o750); err != nil {
		return err
	}
	b, err := prepare(ctx, os.Getenv(addressVariable), os.Getenv(nodeVariable))
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, b.close()) }()
	fmt.Println(b.machine.cores())
	if apart {
		if err := b.machine.separate(); err != nil {
			return err
		}
	}
	if profiles != "" {
		return b.profile(ctx, folder)
	}

	r := Results{Began: time.Now().UTC(), Machine: b.machine}
	for i := range rounds {
		round, err := b.round(ctx, i)
		if err != nil {
			return fmt.Errorf("round %d: %w", i+1, err)
		}
		r.Rounds = append(r.Rounds, round)
	}
	r.Seconds = time.Since(r.Began).Seconds()
	return r.write(folder)
}

// round takes every measurement once with each version. Another version goes first in each round.
func (b *bench) round(ctx context.Context, number int) (Round, error) {
	load, err := os.ReadFile("/proc/loadavg")
	if err != nil {
		return Round{}, err
	}
	round := Round{Load: string(load[:len(load)-1])}
	fmt.Printf("round %d of %d, load %s\n", number+1, rounds, round.Load)
	for _, m := range measures() {
		for _, v := range inTurn(m.versions, number) {
			result, err := b.measure(ctx, m, v)
			if err != nil {
				return Round{}, fmt.Errorf("%s with %s: %w", m.name, v, err)
			}
			fmt.Printf("  %s\n", result)
			round.Runs = append(round.Runs, result)
		}
	}
	return round, nil
}

// inTurn returns the versions in the order for a round.
func inTurn(versions []version, round int) []version {
	first := round % len(versions)
	return slices.Concat(versions[first:], versions[:first])
}

// version is what a measurement is taken with.
type version string

const (
	inGo   version = "go"
	inNode version = "node"
	// inNodes is as many processes of the Node version as there are cores.
	inNodes version = "nodes"
)

// processes returns how many processes a version has for so many slots, and the slots of each.
func (v version) processes(slots int) []int {
	n := 1
	if v == inNodes {
		n = min(runtime.NumCPU(), slots) // the cores that this program may use, and so its workers
	}
	return share(slots, n)
}

// share distributes slots as evenly as possible.
func share(slots, n int) []int {
	shares := make([]int, n)
	for i := range shares {
		shares[i] = slots / n
		if i < slots%n {
			shares[i]++
		}
	}
	return shares
}
