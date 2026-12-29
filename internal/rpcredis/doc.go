// Package rpcredis tests the gRPC server of package rpc on a store in Redis: the calls of
// workers, with a store of package redisstore as the store of the client and as the WorkerStore.
//
// It is a module of its own because its tests need gRPC and the Redis client together. The
// module of the server does not require the Redis client, and the module of the store does not
// require gRPC, so neither is the place for them.
package rpcredis
