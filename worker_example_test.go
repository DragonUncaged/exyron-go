package exyron_test

import (
	"context"
	"encoding/json"
	"fmt"

	exyron "github.com/DragonUncaged/exyron-go"
	"github.com/DragonUncaged/exyron-go/memstore"
)

func ExampleWorker() {
	store := memstore.New()
	defer func() { _ = store.Close() }()

	ctx, stop := context.WithCancel(context.Background())
	worker, err := exyron.NewWorker(store, exyron.WorkerConfig{
		Queues: map[string]int{"greet": 10}, // at most 10 jobs at once
		OnEvent: func(event exyron.Event) {
			if done, ok := event.(exyron.JobCompleted); ok {
				fmt.Println("completed:", done.Name)
				stop() // A real program goes on until it is asked to stop.
			}
		},
	})
	if err != nil {
		panic(err)
	}
	err = worker.Handle("greet", func(_ context.Context, job *exyron.Job) (json.RawMessage, error) {
		var name string
		if err := json.Unmarshal(job.Payload, &name); err != nil {
			return nil, exyron.Permanent(err) // Another run cannot help.
		}
		return json.Marshal("Hello, " + name)
	})
	if err != nil {
		panic(err)
	}

	job := exyron.NewJob("greet", json.RawMessage(`"Ada"`))
	if err := store.Enqueue(ctx, job); err != nil {
		panic(err)
	}
	if err := worker.Run(ctx); err != nil {
		panic(err)
	}

	job, err = store.Job(context.Background(), job.ID)
	if err != nil {
		panic(err)
	}
	fmt.Println(string(job.Result))
	// Output:
	// completed: greet
	// "Hello, Ada"
}
