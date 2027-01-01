// Command enqueue adds a job for each address that it is given. ../worker runs the jobs in another
// process. Start it in the folder examples, with the address of a Redis of yours:
//
//	EXYRON_REDIS_URL=redis://localhost:6390 go run ./mail/enqueue ada@example.com
package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"

	exyron "github.com/DragonUncaged/exyron-go"
	"github.com/DragonUncaged/exyron-go/examples/mail"
	"github.com/DragonUncaged/exyron-go/redisstore"
)

func main() {
	if err := run(context.Background(), os.Args[1:]); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context, addresses []string) error {
	url := os.Getenv("EXYRON_REDIS_URL")
	if url == "" {
		return errors.New("EXYRON_REDIS_URL is not set")
	}
	// The worker has to use the same prefix.
	store, err := redisstore.Open(ctx, url, redisstore.KeyPrefix("exyron-examples"))
	if err != nil {
		return err
	}
	defer func() { _ = store.Close() }()
	client, err := exyron.NewClient(store, exyron.ClientConfig{})
	if err != nil {
		return err
	}

	for _, address := range addresses {
		job, err := mail.Send.Enqueue(ctx, client, mail.Message{To: address, Subject: "Hello"})
		if err != nil {
			return err
		}
		fmt.Println("added job", job.ID, "for", address)
	}
	return nil
}
