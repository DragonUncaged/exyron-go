module github.com/DragonUncaged/exyron-go/internal/interop

go 1.26.0

require (
	github.com/DragonUncaged/exyron-go v0.0.0
	github.com/DragonUncaged/exyron-go/redisstore v0.0.0
	github.com/redis/rueidis v1.0.81
)

require golang.org/x/sys v0.50.0 // indirect

replace (
	github.com/DragonUncaged/exyron-go => ../..
	github.com/DragonUncaged/exyron-go/redisstore => ../../redisstore
)
