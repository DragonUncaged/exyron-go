// A program that keeps its jobs in Redis. check.sh builds and runs it outside this repository.
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"time"

	exyron "github.com/DragonUncaged/exyron-go"
	"github.com/DragonUncaged/exyron-go/redisstore"
)

var greet = exyron.NewTask[string, string]("greet")

func main() {
	ctx, stop := context.WithTimeout(context.Background(), 30*time.Second)
	store, err := redisstore.Open(ctx, os.Getenv("EXYRON_REDIS_URL"), redisstore.KeyPrefix("install-redisstore"))
	check(err)
	client, err := exyron.NewClient(store, exyron.ClientConfig{})
	check(err)
	worker, err := exyron.NewWorker(store, exyron.WorkerConfig{Queues: map[string]int{greet.Queue(): 1}})
	check(err)
	check(exyron.Handle(worker, greet, func(_ context.Context, name string) (string, error) {
		return "Hello, " + name, nil
	}))
	stopped := make(chan error, 1)
	go func() { stopped <- worker.Run(ctx) }()

	greeting, err := greet.Call(ctx, client, "Ada")
	check(err)
	fmt.Println(greeting)

	stop()
	check(<-stopped)
	check(store.Close())
}

func check(err error) {
	if err != nil {
		log.Fatal(err)
	}
}
