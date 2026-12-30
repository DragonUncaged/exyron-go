module github.com/DragonUncaged/exyron-go/redisstore

go 1.26.0

require (
	github.com/DragonUncaged/exyron-go v0.1.0
	github.com/redis/rueidis v1.0.81
)

require golang.org/x/sys v0.50.0 // indirect

// For work in this repository: the main library is the one beside this folder. Go ignores this
// line in a program that uses this module, and takes the version above.
replace github.com/DragonUncaged/exyron-go => ../
