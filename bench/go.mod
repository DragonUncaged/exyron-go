module github.com/DragonUncaged/exyron-go/bench

go 1.26.0

require (
	github.com/DragonUncaged/exyron-go v0.1.0
	github.com/DragonUncaged/exyron-go/redisstore v0.1.0
	github.com/redis/rueidis v1.0.81
	golang.org/x/sys v0.50.0
)

replace (
	github.com/DragonUncaged/exyron-go => ../
	github.com/DragonUncaged/exyron-go/redisstore => ../redisstore
)
