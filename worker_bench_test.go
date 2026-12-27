package exyron_test

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"

	exyron "github.com/DragonUncaged/exyron-go"
	"github.com/DragonUncaged/exyron-go/memstore"
)

// BenchmarkWorker runs jobs that do nothing, on the store in memory. All of them wait before
// the clock starts, so the numbers hold claiming, running and completing.
func BenchmarkWorker(b *testing.B) {
	for _, slots := range []int{1, 10, 100, 1000} {
		b.Run(fmt.Sprintf("slots=%d", slots), func(b *testing.B) {
			benchmarkJobs(b, slots, nil, handlePlain)
		})
	}
}

// BenchmarkTask is BenchmarkWorker with a typed task.
func BenchmarkTask(b *testing.B) {
	for _, slots := range []int{1, 100} {
		b.Run(fmt.Sprintf("slots=%d", slots), func(b *testing.B) {
			benchmarkJobs(b, slots, nil, func(worker *exyron.Worker, done func()) error {
				type mail struct {
					To string `json:"to"`
				}
				return exyron.Handle(worker, exyron.NewTask[mail, exyron.None]("work"), exyron.NoResult(func(context.Context, mail) error {
					done()
					return nil
				}))
			})
		})
	}
}

// BenchmarkMiddleware is BenchmarkWorker with three middlewares that do nothing.
func BenchmarkMiddleware(b *testing.B) {
	pass := func(next exyron.Handler) exyron.Handler {
		return func(ctx context.Context, job *exyron.Job) (json.RawMessage, error) { return next(ctx, job) }
	}
	for _, slots := range []int{1, 100} {
		b.Run(fmt.Sprintf("slots=%d", slots), func(b *testing.B) {
			benchmarkJobs(b, slots, []exyron.Middleware{pass, pass, pass}, handlePlain)
		})
	}
}

func handlePlain(worker *exyron.Worker, done func()) error {
	return worker.Handle("work", func(context.Context, *exyron.Job) (json.RawMessage, error) {
		done()
		return nil, nil
	})
}

func benchmarkJobs(b *testing.B, slots int, middleware []exyron.Middleware, handle func(worker *exyron.Worker, done func()) error) {
	store := memstore.New()
	jobs := make([]*exyron.Job, b.N)
	for i := range jobs {
		jobs[i] = exyron.NewJob("work", json.RawMessage(`{"to":"a@example.com"}`))
	}
	if err := store.Enqueue(b.Context(), jobs...); err != nil {
		b.Fatal(err)
	}
	worker, err := exyron.NewWorker(store, exyron.WorkerConfig{Queues: map[string]int{"work": slots}, Middleware: middleware})
	if err != nil {
		b.Fatal(err)
	}
	ctx, stop := context.WithCancel(b.Context())
	done := make(chan struct{}, b.N)
	if err := handle(worker, func() { done <- struct{}{} }); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	ended := make(chan error, 1)
	go func() { ended <- worker.Run(ctx) }()
	for range b.N {
		<-done
	}
	stop()
	if err := <-ended; err != nil {
		b.Fatal(err)
	}
}

// BenchmarkEnqueue makes a job from a typed input and adds it.
func BenchmarkEnqueue(b *testing.B) {
	client, err := exyron.NewClient(memstore.New(), exyron.ClientConfig{})
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		if _, err := ResizeImage.Enqueue(b.Context(), client, Resize{URL: "cat.png", Width: 200}); err != nil {
			b.Fatal(err)
		}
	}
}
