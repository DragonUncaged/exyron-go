package memstore_test

import (
	"encoding/json"
	"fmt"
	"testing"

	exyron "github.com/DragonUncaged/exyron-go"
	"github.com/DragonUncaged/exyron-go/memstore"
)

// BenchmarkStore measures one call for one job while others wait in the queue. Their number
// stays within one percent, or within one job.
func BenchmarkStore(b *testing.B) {
	for _, waiting := range []int{1, 1_000, 100_000} {
		for _, timed := range []string{"Enqueue", "Claim", "Complete"} {
			b.Run(fmt.Sprintf("%s/waiting=%d", timed, waiting), func(b *testing.B) {
				benchmark(b, waiting, timed)
			})
		}
	}
}

func benchmark(b *testing.B, waiting int, timed string) {
	store := memstore.New()
	defer func() { _ = store.Close() }()
	jobs := func(n int) []*exyron.Job {
		list := make([]*exyron.Job, n)
		for i := range list {
			list[i] = exyron.NewJob("work", json.RawMessage(`{"to":"a@example.com"}`))
		}
		return list
	}
	if err := store.Enqueue(b.Context(), jobs(waiting)...); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	b.StopTimer()
	step := func(name string, n int, f func(i int) error) {
		if name == timed {
			b.StartTimer()
			defer b.StopTimer()
		}
		for i := range n {
			if err := f(i); err != nil {
				b.Fatal(err)
			}
		}
	}
	batch := max(1, waiting/100)
	for done := 0; done < b.N; done += batch {
		n := min(batch, b.N-done)
		added, claims := jobs(n), make([]exyron.Claim, n)
		step("Enqueue", n, func(i int) error { return store.Enqueue(b.Context(), added[i]) })
		step("Claim", n, func(i int) error {
			got, err := store.Claim(b.Context(), "work", 1)
			if err == nil {
				claims[i] = got[0]
			}
			return err
		})
		step("Complete", n, func(i int) error { return store.Complete(b.Context(), claims[i], nil) })
	}
}
