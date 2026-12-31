// A gRPC server on a store in Redis, with a caller that adds a job and a worker that runs it.
// check.sh builds and runs it outside this repository.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net"
	"os"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/types/known/durationpb"

	exyron "github.com/DragonUncaged/exyron-go"
	"github.com/DragonUncaged/exyron-go/redisstore"
	"github.com/DragonUncaged/exyron-go/rpc"
	"github.com/DragonUncaged/exyron-go/rpc/queuev1"
)

func main() {
	ctx, stop := context.WithTimeout(context.Background(), 30*time.Second)
	store, err := redisstore.Open(ctx, os.Getenv("EXYRON_REDIS_URL"), redisstore.KeyPrefix("install-rpc"))
	check(err)
	client, err := exyron.NewClient(store, exyron.ClientConfig{})
	check(err)
	server, err := rpc.NewServer(client, rpc.Config{
		Authenticate: rpc.Tokens(map[string]rpc.Identity{
			"a-long-random-text": {Name: "both", Queues: []string{"mail"}, CanEnqueue: true, CanWork: true},
		}),
		WorkerStore: store,
	})
	check(err)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	check(err)
	stopped := make(chan error, 1)
	go func() { stopped <- server.Run(ctx, listener) }()

	conn, err := grpc.NewClient(listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	check(err)
	caller, worker := queuev1.NewClientServiceClient(conn), queuev1.NewWorkerServiceClient(conn)
	signedIn := metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer a-long-random-text")

	added, err := caller.Enqueue(signedIn, &queuev1.EnqueueRequest{Job: &queuev1.NewJob{
		Name: "greet", PayloadJson: []byte(`"Ada"`), Options: &queuev1.EnqueueOptions{Queue: "mail"},
	}})
	check(err)
	fetched, err := worker.FetchJobs(signedIn, &queuev1.FetchJobsRequest{
		Queue: "mail", MaxJobs: 1, Wait: durationpb.New(10 * time.Second),
	})
	check(err)
	for _, assignment := range fetched.GetAssignments() {
		var name string
		check(json.Unmarshal(assignment.GetJob().GetPayloadJson(), &name))
		greeting, err := json.Marshal("Hello, " + name)
		check(err)
		_, err = worker.FinishJob(signedIn, &queuev1.FinishJobRequest{Outcome: &queuev1.Outcome{
			Claim:  assignment.GetClaim(),
			Result: &queuev1.Outcome_Success{Success: &queuev1.Success{ResultJson: greeting}},
		}})
		check(err)
	}
	ended, err := caller.AwaitJob(signedIn, &queuev1.AwaitJobRequest{JobId: added.GetJobId()})
	check(err)
	fmt.Println(string(ended.GetResultJson()))

	check(conn.Close())
	stop()
	check(<-stopped)
	check(store.Close())
}

func check(err error) {
	if err != nil {
		log.Fatal(err)
	}
}
