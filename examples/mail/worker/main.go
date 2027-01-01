// Command worker runs the jobs that ../enqueue adds, until you stop it with Ctrl-C. Start it in the
// folder examples, with the address of a Redis of yours:
//
//	EXYRON_REDIS_URL=redis://localhost:6390 go run ./mail/worker
package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"

	exyron "github.com/DragonUncaged/exyron-go"
	"github.com/DragonUncaged/exyron-go/examples/mail"
	"github.com/DragonUncaged/exyron-go/redisstore"
)

func main() {
	// When ctx ends, the worker takes no more jobs and lets the running ones finish.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err := run(ctx)
	stop()
	if err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context) error {
	url := os.Getenv("EXYRON_REDIS_URL")
	if url == "" {
		return errors.New("EXYRON_REDIS_URL is not set")
	}
	// The program that adds the jobs has to use the same prefix.
	store, err := redisstore.Open(ctx, url, redisstore.KeyPrefix("exyron-examples"))
	if err != nil {
		return err
	}
	defer func() { _ = store.Close() }()

	worker, err := exyron.NewWorker(store, exyron.WorkerConfig{
		Queues:  map[string]int{mail.Send.Queue(): 20}, // at most 20 jobs at once
		OnEvent: logTrouble,
	})
	if err != nil {
		return err
	}
	if err := exyron.Handle(worker, mail.Send, exyron.NoResult(send)); err != nil {
		return err
	}
	return worker.Run(ctx)
}

// send is where a real program would talk to a mail server. A job can run more than once, so give
// such a server the ID of the job, which is the same in each run, and let it drop the second mail.
func send(ctx context.Context, message mail.Message) error {
	job, ok := exyron.JobFromContext(ctx)
	if !ok {
		return errors.New("there is no job")
	}
	if message.To == "" {
		return exyron.Permanent(errors.New("the mail has no address")) // Another run cannot help.
	}
	fmt.Printf("mail to %s: %s (job %s, run %d)\n", message.To, message.Subject, job.ID, job.Attempt)
	return nil
}

func logTrouble(event exyron.Event) {
	switch e := event.(type) {
	case exyron.JobRetried:
		log.Printf("job %s failed and runs again in %v: %v", e.ID, e.Delay, e.Err)
	case exyron.JobDead:
		log.Printf("job %s is given up: %v", e.ID, e.Err)
	case exyron.StoreFailed:
		log.Printf("Redis: %s: %v", e.Call, e.Err)
	}
}
