package exyron_test

import (
	"os"
	"os/exec"
	"path/filepath"
	"testing"
)

// A store that needs a driver is a module of its own beside this one, as redisstore is. This is
// what such a module can do with the packages here, the internal ones included.
const storeModule = `package redisstore

import (
	"math/rand/v2"

	exyron "github.com/DragonUncaged/exyron-go"
	"github.com/DragonUncaged/exyron-go/internal/fault"
	"github.com/DragonUncaged/exyron-go/internal/format"
	"github.com/DragonUncaged/exyron-go/internal/nextrun"
)

func Lost(id string) error { return fault.New(exyron.ErrClaimLost, "%q", id) }

func Add(name string) ([]string, error) { return format.Encode(exyron.NewJob(name, []byte("null"))) }

func Run(reply []string, handler func(*exyron.Job) error) (nextrun.Decision, error) {
	claims, err := format.DecodeClaims(reply)
	if err != nil || claims[0].Err != nil {
		return nextrun.Decision{}, exyron.Permanent(claims[0].Err)
	}
	job := claims[0].Job
	run := nextrun.Run{
		Attempt: job.Attempt, MaxAttempts: job.MaxAttempts, Backoff: string(job.Backoff),
		BackoffBase: job.BackoffBase, BackoffCap: job.BackoffCap, BackoffJitter: job.BackoffJitter,
	}
	return nextrun.Decide(run, handler(job), rand.Float64), nil
}
`

// The build fails if a store cannot import what it needs, or if the packages import each
// other in a circle.
func TestStoreModuleBuilds(t *testing.T) {
	root, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	for name, text := range map[string]string{
		"store.go": storeModule,
		"go.mod": "module github.com/DragonUncaged/exyron-go/redisstore\n\ngo 1.26.0\n\n" +
			"require github.com/DragonUncaged/exyron-go v0.0.0\n\n" +
			"replace github.com/DragonUncaged/exyron-go => " + root + "\n",
	} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	build := exec.CommandContext(t.Context(), "go", "build", "./...")
	build.Dir = dir
	build.Env = append(os.Environ(), "GOWORK=off", "GOFLAGS=")
	if output, err := build.CombinedOutput(); err != nil {
		t.Errorf("a store module does not build: %v\n%s", err, output)
	}
}
