package exyron_test

import (
	"context"
	"errors"
	"fmt"
	"time"

	exyron "github.com/DragonUncaged/exyron-go"
	"github.com/DragonUncaged/exyron-go/memstore"
)

func ExampleTask_Call() {
	store := memstore.New()

	// The program that runs the jobs:
	worker, err := exyron.NewWorker(store, exyron.WorkerConfig{Queues: map[string]int{ResizeImage.Queue(): 5}})
	if err != nil {
		panic(err)
	}
	if err := exyron.Handle(worker, ResizeImage, resizeImage); err != nil {
		panic(err)
	}
	running, stop := context.WithCancel(context.Background())
	stopped := make(chan error, 1)
	go func() { stopped <- worker.Run(running) }()

	// The program that needs the answer:
	client, err := exyron.NewClient(store, exyron.ClientConfig{})
	if err != nil {
		panic(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second) // for the wait
	defer cancel()
	small, err := ResizeImage.Call(ctx, client, Resize{URL: "cat.png", Width: 200})
	if err != nil {
		panic(err)
	}
	fmt.Println(small.URL)

	stop()
	if err := <-stopped; err != nil {
		panic(err)
	}
	// Output: cat.png?w=200
}

// A job goes on when the call that added it gives up, and its result can be had later.
func ExampleTask_Await() {
	store := memstore.New()
	client, err := exyron.NewClient(store, exyron.ClientConfig{})
	if err != nil {
		panic(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	_, err = ResizeImage.Call(ctx, client, Resize{URL: "cat.png", Width: 200}) // No worker runs yet.
	fmt.Println(errors.Is(err, context.DeadlineExceeded))

	var failed *exyron.CallError
	if !errors.As(err, &failed) || !failed.Added {
		panic(err)
	}
	id := failed.Job.ID // Any program that uses the same store can wait with it.

	err = runAll(store, 1, exyron.WorkerConfig{}, func(worker *exyron.Worker) error {
		return exyron.Handle(worker, ResizeImage, resizeImage)
	})
	if err != nil {
		panic(err)
	}
	small, err := ResizeImage.Await(context.Background(), client, id)
	fmt.Println(small.URL, err)
	// Output:
	// true
	// cat.png?w=200 <nil>
}
