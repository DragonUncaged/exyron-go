// Package queuev1 is the Go code for the gRPC definition exyron.queue.v1, which is in
// proto/exyron/queue/v1/queue.proto of this module. The comments there say what each method and
// each field does.
//
// A Go program that can reach the store does not need this package: it uses the package exyron
// itself. This one is for the server in the package rpc, and for a Go program that can only reach
// such a server. It gets a client from [NewClientServiceClient] to add jobs and wait for them, and
// one from [NewWorkerServiceClient] to run jobs.
//
// The other files of this package are made from the definition by a program, and are never
// changed by hand. The files buf.yaml and buf.gen.yaml of the module say how they are made.
package queuev1
