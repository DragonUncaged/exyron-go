// Package queuev1 is the Go code for the gRPC definition exyron.queue.v1, which is in
// proto/exyron/queue/v1/queue.proto of this module. The comments there say what each method and
// each field does.
//
// A Go program that can reach the store does not need this package: it uses the package exyron
// itself. This one is for the server in the package rpc, and for a Go program that can only reach
// such a server, which gets a client from [NewClientServiceClient].
//
// Everything but this file is generated. Change the definition, never the code: the files
// buf.yaml and buf.gen.yaml beside the definition say how the code is made.
package queuev1
