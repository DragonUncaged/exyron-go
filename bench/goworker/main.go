// Command goworker runs jobs with the Go version of Exyron, as a user would who changes no setting.
// nodeworker does the same with the Node version.
//
// It prints "ready" once it is connected, begins to work when it gets a line, and stops when its
// input ends. Then it prints a work.Report.
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"runtime"
	"runtime/pprof"
	"strconv"
	"sync"
	"sync/atomic"

	exyron "github.com/DragonUncaged/exyron-go"
	"github.com/DragonUncaged/exyron-go/bench/internal/work"
	"github.com/DragonUncaged/exyron-go/redisstore"
)

func main() {
	if err := run(context.Background(), os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "goworker:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string) (err error) {
	if len(args) != 3 {
		return errors.New("usage: goworker <key prefix> <kind of work> <slots>, with the URL of Redis in EXYRON_REDIS_URL")
	}
	slots, err := strconv.Atoi(args[2])
	if err != nil {
		return err
	}
	// These two are set only for profiles, and never for a run that is measured.
	cpuProfile, heapProfile := os.Getenv("BENCH_CPU_PROFILE"), os.Getenv("BENCH_HEAP_PROFILE")
	if heapProfile != "" {
		runtime.MemProfileRate = 1024
	}

	store, err := redisstore.Open(ctx, os.Getenv("EXYRON_REDIS_URL"), redisstore.KeyPrefix(args[0]))
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, store.Close()) }()
	worker, err := exyron.NewWorker(store, exyron.WorkerConfig{Queues: map[string]int{work.Name: slots}})
	if err != nil {
		return err
	}
	var n notes
	if err := handle(worker, work.Kind(args[1]), &n); err != nil {
		return err
	}

	input := bufio.NewReader(os.Stdin)
	fmt.Println("ready")
	if _, err := input.ReadString('\n'); err != nil {
		return fmt.Errorf("wait for the start: %w", err)
	}
	if cpuProfile != "" {
		file, err := os.Create(cpuProfile) //nolint:gosec // The variable is there to name this file.
		if err != nil {
			return err
		}
		if err := pprof.StartCPUProfile(file); err != nil {
			return err
		}
		defer pprof.StopCPUProfile()
	}

	ctx, stop := context.WithCancel(ctx)
	defer stop()
	ended := make(chan error, 1)
	go func() { ended <- worker.Run(ctx) }()
	asked := make(chan error, 1)
	go func() {
		_, err := io.Copy(io.Discard, input)
		asked <- err
	}()
	select {
	case err := <-ended:
		return fmt.Errorf("the worker ended by itself: %w", err)
	case err := <-asked:
		if err != nil {
			return err
		}
	}
	if heapProfile != "" {
		if err := writeHeap(heapProfile); err != nil {
			return err
		}
	}
	stop()
	if err := <-ended; err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(n.report())
}

// notes is what the handlers of a run write down.
type notes struct {
	ran   atomic.Int64
	mu    sync.Mutex
	waits []int64
}

func (n *notes) report() work.Report {
	n.mu.Lock()
	defer n.mu.Unlock()
	return work.Report{Ran: n.ran.Load(), Waits: n.waits}
}

func handle(worker *exyron.Worker, kind work.Kind, n *notes) error {
	silent := exyron.NewTask[work.Payload, exyron.None](work.Name)
	switch kind {
	case work.Nothing:
		return exyron.Handle(worker, silent, exyron.NoResult(func(context.Context, work.Payload) error {
			n.ran.Add(1)
			return nil
		}))
	case work.Hash:
		block := work.Block()
		task := exyron.NewTask[work.Payload, string](work.Name)
		return exyron.Handle(worker, task, func(context.Context, work.Payload) (string, error) {
			n.ran.Add(1)
			return work.HashOf(block), nil
		})
	case work.Clock:
		return exyron.Handle(worker, silent, exyron.NoResult(func(_ context.Context, in work.Payload) error {
			now, err := work.Now()
			if err != nil {
				return err
			}
			n.ran.Add(1)
			n.mu.Lock()
			defer n.mu.Unlock()
			n.waits = append(n.waits, now-in.At)
			return nil
		}))
	}
	return fmt.Errorf("there is no kind of work %q", kind)
}

// writeHeap writes what is in use on the heap, and beside it where the rest of the memory is.
func writeHeap(name string) error {
	var stats runtime.MemStats
	runtime.ReadMemStats(&stats)
	text := fmt.Sprintf(`sys             %d
heap sys        %d
heap in use     %d
heap allocated  %d
heap idle       %d
heap released   %d
stacks          %d
collector       %d
other           %d
collections     %d
goroutines      %d
`, stats.Sys, stats.HeapSys, stats.HeapInuse, stats.HeapAlloc, stats.HeapIdle, stats.HeapReleased,
		stats.StackSys, stats.GCSys, stats.OtherSys, stats.NumGC, runtime.NumGoroutine())
	if err := os.WriteFile(name+".txt", []byte(text), 0o600); err != nil { //nolint:gosec // see below
		return err
	}
	file, err := os.Create(name) //nolint:gosec // The variable is there to name this file.
	if err != nil {
		return err
	}
	return errors.Join(pprof.Lookup("heap").WriteTo(file, 0), file.Close())
}
