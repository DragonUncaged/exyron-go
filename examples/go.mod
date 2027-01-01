module github.com/DragonUncaged/exyron-go/examples

go 1.26.0

require (
	github.com/DragonUncaged/exyron-go v0.1.0
	github.com/DragonUncaged/exyron-go/redisstore v0.1.0
	github.com/DragonUncaged/exyron-go/rpc v0.1.0
	google.golang.org/grpc v1.86.0
)

require (
	github.com/redis/rueidis v1.0.81 // indirect
	golang.org/x/net v0.65.0 // indirect
	golang.org/x/sys v0.51.0 // indirect
	golang.org/x/text v0.45.0 // indirect
	google.golang.org/genproto/googleapis/rpc v0.0.0-20260921155816-b14227669459 // indirect
	google.golang.org/protobuf v1.36.12 // indirect
)

// The programs use the library beside this folder. Leave this out in a program of your own.
replace (
	github.com/DragonUncaged/exyron-go => ../
	github.com/DragonUncaged/exyron-go/redisstore => ../redisstore
	github.com/DragonUncaged/exyron-go/rpc => ../rpc
)
