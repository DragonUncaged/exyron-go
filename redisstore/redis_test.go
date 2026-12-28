package redisstore

import (
	"context"
	"errors"
	"net/url"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/redis/rueidis"

	exyron "github.com/DragonUncaged/exyron-go"
	"github.com/DragonUncaged/exyron-go/internal/ulid"
)

// addressVariable names the environment variable with the URL of the Redis to test with.
const addressVariable = "EXYRON_REDIS_URL"

// server returns the URL of the Redis to test with, and skips the test if there is none.
func server(t *testing.T) string {
	t.Helper()
	address := os.Getenv(addressVariable)
	if address == "" {
		if os.Getenv("GITHUB_ACTIONS") != "" {
			t.Fatalf("%s is not set", addressVariable)
		}
		t.Skipf("skipped: %s is not set, for example to redis://localhost:6390", addressVariable)
	}
	u, err := url.Parse(address)
	if err != nil {
		t.Fatalf("%s is not a URL", addressVariable)
	}
	// A Redis on the usual port is likely to hold data that somebody needs.
	if port := u.Port(); port == "" || port == "6379" {
		t.Fatalf("%s names port 6379, where the tests do not run", addressVariable)
	}
	return address
}

// area is a part of the server with a key prefix of its own, and a connection to look into it.
type area struct {
	*testing.T
	url    string
	prefix string
	redis  rueidis.Client
}

func newArea(t *testing.T) area {
	t.Helper()
	address := server(t)
	option, err := rueidis.ParseURL(address)
	if err != nil {
		t.Fatal(err)
	}
	option.DisableCache = true
	client, err := rueidis.NewClient(option)
	if err != nil {
		t.Fatal(err)
	}
	a := area{T: t, url: address, prefix: "test-" + ulid.New(), redis: client}
	t.Cleanup(func() {
		a.clean()
		client.Close()
	})
	return a
}

// do runs a command and returns the reply. The test ends if Redis refuses it.
func (a area) do(command ...string) rueidis.RedisResult {
	a.Helper()
	reply := a.redis.Do(context.WithoutCancel(a.Context()), a.redis.B().Arbitrary(command...).Build())
	if err := reply.Error(); err != nil && !rueidis.IsRedisNil(err) {
		a.Fatalf("%s: %v", command[0], err)
	}
	return reply
}

// keys returns the names of all keys in the area, sorted.
func (a area) keys() (names []string) {
	a.Helper()
	for cursor := uint64(0); ; {
		ctx := context.WithoutCancel(a.Context())
		entry, err := a.redis.Do(ctx, a.redis.B().Scan().Cursor(cursor).Match(a.prefix+":*").Count(1000).Build()).AsScanEntry()
		if err != nil {
			a.Fatalf("SCAN: %v", err)
		}
		names = append(names, entry.Elements...)
		if cursor = entry.Cursor; cursor == 0 {
			slices.Sort(names)
			return slices.Compact(names) // SCAN can return a name twice.
		}
	}
}

func (a area) clean() {
	a.Helper()
	for _, name := range a.keys() {
		a.do("DEL", name)
	}
}

// open opens a store in the area, over another way to the server if address is not empty.
func (a area) open(address string, options ...Option) *Store {
	a.Helper()
	if address == "" {
		address = a.url
	}
	store, err := Open(a.Context(), address, append([]Option{KeyPrefix(a.prefix)}, options...)...)
	if err != nil {
		a.Fatalf("Open: %v", err)
	}
	a.Cleanup(func() { _ = store.Close() })
	return store
}

// loadAll gives Redis all scripts, so that the next EVALSHA runs one.
func (a area) loadAll() {
	a.Helper()
	all, err := loadScripts()
	if err != nil {
		a.Fatal(err)
	}
	for _, script := range []script{
		all.enqueueJobs, all.scheduleJob, all.promoteJobs, all.claimJobs, all.ackJob,
		all.nackJob, all.returnHeldJobs, all.confirmJobs, all.recoverJobs, all.lookForJobs, all.activateJob,
		all.ackAndClaim,
	} {
		a.do("SCRIPT", "LOAD", script.text)
	}
}

func (a area) ok(err error) {
	a.Helper()
	if err != nil {
		a.Fatal(err)
	}
}

func (a area) is(err, want error) {
	a.Helper()
	if !errors.Is(err, want) {
		a.Fatalf("the error is %v, want one that is %q", err, want)
	}
}

func newJob() *exyron.Job { return exyron.NewJob("work", []byte(`{"n":1}`)) }

// add adds a new job and returns it.
func (a area) add(store *Store) *exyron.Job {
	a.Helper()
	job := newJob()
	a.ok(store.Enqueue(a.Context(), job))
	return job
}

// claim returns the only job that is ready.
func (a area) claim(store *Store) exyron.Claim {
	a.Helper()
	claims, err := store.Claim(a.Context(), "work", 10)
	a.ok(err)
	if len(claims) != 1 {
		a.Fatalf("Claim returned %d jobs, want 1", len(claims))
	}
	return claims[0]
}

func (a area) read(store *Store, id string) *exyron.Job {
	a.Helper()
	job, err := store.Job(a.Context(), id)
	a.ok(err)
	return job
}

// until waits for something that has to happen soon.
func until(t *testing.T, what string, done func() bool) {
	t.Helper()
	for limit := time.Now().Add(10 * time.Second); !done(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(limit) {
			t.Fatalf("there is still not: %s", what)
		}
	}
}
