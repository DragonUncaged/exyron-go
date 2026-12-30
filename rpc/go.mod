module github.com/DragonUncaged/exyron-go/rpc

go 1.26.0

require (
	github.com/DragonUncaged/exyron-go v0.1.0
	google.golang.org/grpc v1.86.0
	google.golang.org/protobuf v1.36.12
)

require (
	golang.org/x/net v0.65.0 // indirect
	golang.org/x/sys v0.51.0 // indirect
	golang.org/x/text v0.45.0 // indirect
	google.golang.org/genproto/googleapis/rpc v0.0.0-20260921155816-b14227669459 // indirect
)

// For work in this repository: the main library is the one beside this folder. Go ignores this
// line in a program that uses this module, and takes the version above.
replace github.com/DragonUncaged/exyron-go => ../
