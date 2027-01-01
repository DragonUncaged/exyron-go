// Command grpcserver lets programs in any language use the queue of ../mail over gRPC. One token
// signs in callers that add jobs, and another one workers that run them. Start it in the folder
// examples, with the address of a Redis of yours:
//
//	SHOP_TOKEN=<secret> MAILER_TOKEN=<secret> EXYRON_REDIS_URL=redis://localhost:6390 go run ./grpcserver
package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"

	exyron "github.com/DragonUncaged/exyron-go"
	"github.com/DragonUncaged/exyron-go/redisstore"
	"github.com/DragonUncaged/exyron-go/rpc"
)

func main() {
	// Without TLS the server runs only on an address that no other machine reaches. To serve a
	// network, set TLS in the rpc.Config below.
	listen := flag.String("listen", "127.0.0.1:50051", "the address to serve on")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err := run(ctx, *listen)
	stop()
	if err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context, address string) error {
	url, shop, mailer := os.Getenv("EXYRON_REDIS_URL"), os.Getenv("SHOP_TOKEN"), os.Getenv("MAILER_TOKEN")
	if url == "" || shop == "" || mailer == "" {
		return errors.New("EXYRON_REDIS_URL, SHOP_TOKEN and MAILER_TOKEN have to be set")
	}
	store, err := redisstore.Open(ctx, url, redisstore.KeyPrefix("exyron-examples"))
	if err != nil {
		return err
	}
	defer func() { _ = store.Close() }()
	client, err := exyron.NewClient(store, exyron.ClientConfig{})
	if err != nil {
		return err
	}

	server, err := rpc.NewServer(client, rpc.Config{
		Authenticate: rpc.Tokens(map[string]rpc.Identity{
			shop:   {Name: "shop", Queues: []string{"mail.send"}, CanEnqueue: true},
			mailer: {Name: "mailer", Queues: []string{"mail.send"}, CanWork: true},
		}),
		WorkerStore: store, // the store of the client, for the callers that run jobs
		OnError:     func(_ context.Context, err error) { log.Print(err) },
	})
	if err != nil {
		return err
	}
	log.Println("starting on", address)
	return server.ListenAndRun(ctx, address)
}
