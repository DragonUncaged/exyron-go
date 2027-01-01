// Command call adds a job, waits for its result and prints it. The worker is part of the program to
// keep the example short. It could run in any other program on the same Redis. Start it in the folder
// examples, with the address of a Redis of yours:
//
//	EXYRON_REDIS_URL=redis://localhost:6390 go run ./call "how many words are these"
package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"strings"
	"time"

	exyron "github.com/DragonUncaged/exyron-go"
	"github.com/DragonUncaged/exyron-go/redisstore"
)

type request struct {
	Text string `json:"text"`
}

type answer struct {
	Words int `json:"words"`
}

var countWords = exyron.NewTask[request, answer]("text.count-words") //nolint:gochecknoglobals // a task never changes

func main() {
	if err := run(context.Background(), strings.Join(os.Args[1:], " ")); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context, text string) error {
	url := os.Getenv("EXYRON_REDIS_URL")
	if url == "" {
		return errors.New("EXYRON_REDIS_URL is not set")
	}
	store, err := redisstore.Open(ctx, url, redisstore.KeyPrefix("exyron-examples"))
	if err != nil {
		return err
	}
	defer func() { _ = store.Close() }()

	// The side that runs the job.
	worker, err := exyron.NewWorker(store, exyron.WorkerConfig{Queues: map[string]int{countWords.Queue(): 5}})
	if err != nil {
		return err
	}
	if err := exyron.Handle(worker, countWords, count); err != nil {
		return err
	}
	working, stop := context.WithCancel(ctx)
	defer stop()
	stopped := make(chan error, 1)
	go func() { stopped <- worker.Run(working) }()

	// The side that needs the result.
	client, err := exyron.NewClient(store, exyron.ClientConfig{})
	if err != nil {
		return err
	}
	waiting, cancel := context.WithTimeout(ctx, 30*time.Second) // This limits the wait, not the job.
	defer cancel()
	result, err := countWords.Call(waiting, client, request{Text: text})
	stop()
	if err := errors.Join(err, <-stopped); err != nil {
		return err
	}
	fmt.Println(result.Words, "words")
	return nil
}

func count(_ context.Context, in request) (answer, error) {
	return answer{Words: len(strings.Fields(in.Text))}, nil
}
