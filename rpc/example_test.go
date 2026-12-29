package rpc_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"sync"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"

	"github.com/DragonUncaged/exyron-go"
	"github.com/DragonUncaged/exyron-go/memstore"
	"github.com/DragonUncaged/exyron-go/rpc"
	"github.com/DragonUncaged/exyron-go/rpc/queuev1"
)

// A server on the loopback address, a worker that runs the jobs, and a caller that calls one.
// The caller is written in Go here. A program in any other language does the same with the
// client that is generated from the definition for its language.
func Example() {
	store := memstore.New()
	defer func() { _ = store.Close() }()
	client, err := exyron.NewClient(store, exyron.ClientConfig{})
	if err != nil {
		panic(err)
	}

	// The worker reaches the store itself. It does not go through the server.
	worker, err := exyron.NewWorker(store, exyron.WorkerConfig{Queues: map[string]int{"mail": 2}})
	if err != nil {
		panic(err)
	}
	err = worker.Handle("greet", func(_ context.Context, job *exyron.Job) (json.RawMessage, error) {
		var name string
		if err := json.Unmarshal(job.Payload, &name); err != nil {
			return nil, exyron.Permanent(err)
		}
		return json.Marshal("Hello, " + name)
	})
	if err != nil {
		panic(err)
	}

	// The server knows one caller, which may add jobs to the queue "mail" and read them.
	server, err := rpc.NewServer(client, rpc.Config{
		Authenticate: rpc.Tokens(map[string]rpc.Identity{
			"a-long-random-text": {Name: "shop", Queues: []string{"mail"}, CanEnqueue: true},
		}),
	})
	if err != nil {
		panic(err)
	}
	// Without TLS the server runs only on a loopback address.
	ctx, stop := context.WithCancel(context.Background())
	var listen net.ListenConfig
	listener, err := listen.Listen(ctx, "tcp", "127.0.0.1:0")
	if err != nil {
		panic(err)
	}
	var running sync.WaitGroup
	running.Go(func() { _ = worker.Run(ctx) })
	running.Go(func() { _ = server.Run(ctx, listener) })

	// The caller.
	conn, err := grpc.NewClient("passthrough:///"+listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		panic(err)
	}
	caller := metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer a-long-random-text")
	response, err := queuev1.NewClientServiceClient(conn).Call(caller, &queuev1.CallRequest{Job: &queuev1.NewJob{
		Name:        "greet",
		PayloadJson: []byte(`"Ada"`),
		Options:     &queuev1.EnqueueOptions{Queue: "mail"},
	}})
	if err != nil {
		panic(err)
	}
	fmt.Println(string(response.GetResultJson()))

	_ = conn.Close()
	stop()
	running.Wait()
	// Output: "Hello, Ada"
}
