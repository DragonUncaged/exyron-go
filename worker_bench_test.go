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
			store := memstore.New()
			jobs := make([]*exyron.Job, b.N)
			for i := range jobs {
				jobs[i] = exyron.NewJob("work", json.RawMessage(`{"to":"a@example.com"}`))
			}
			if err := store.Enqueue(b.Context(), jobs...); err != nil {
				b.Fatal(err)
			}
			worker, err := exyron.NewWorker(store, exyron.WorkerConfig{Queues: map[string]int{"work": slots}})
			if err != nil {
				b.Fatal(err)
			}
			ctx, stop := context.WithCancel(b.Context())
			done := make(chan struct{}, b.N)
			err = worker.Handle("work", func(context.Context, *exyron.Job) (json.RawMessage, error) {
				done <- struct{}{}
				return nil, nil
			})
			if err != nil {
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
		})
	}
}
