package redisstore_test

import (
	"context"
	"encoding/json"

	exyron "github.com/DragonUncaged/exyron-go"
	"github.com/DragonUncaged/exyron-go/redisstore"
)

func ExampleOpen() {
	ctx := context.Background()
	store, err := redisstore.Open(ctx, "redis://localhost:6379", redisstore.KeyPrefix("shop"))
	if err != nil {
		panic(err)
	}
	defer func() { _ = store.Close() }()

	job := exyron.NewJob("greet", json.RawMessage(`"Ada"`))
	if err := store.Enqueue(ctx, job); err != nil {
		panic(err)
	}
}
