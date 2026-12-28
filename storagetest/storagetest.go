// Package storagetest checks the [exyron.Storage] contract. A store with a server
// needs its own tests for format version mismatches and calls that fail partway
// through because the connection is lost. Every store of this project has to pass
// the suite, and you can use it to test a store of your own:
//
//	func TestStore(t *testing.T) {
//		storagetest.Run(t, func(t *testing.T) exyron.Storage { return open(t) })
//	}
//
// A failure starts with the promise that was broken.
package storagetest

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	exyron "github.com/DragonUncaged/exyron-go"
	"github.com/DragonUncaged/exyron-go/internal/ulid"
)

// Run checks a store. It calls newStore for each subtest and closes the store at its end.
//
// All stores that newStore returns may share one server. Each subtest has queues of its own
// and leaves its jobs there. Promote operates on all queues, so the suite also promotes
// other programs' due jobs, and a large backlog of those jobs can make a subtest fail.
// Give the suite a key prefix or schema that no other program uses. The subtests run in
// parallel, at most as many at once as the flag -parallel says.
//
// The subtests expect that a call takes well under 100 ms, apart from one that waits.
// With a slower store, a subtest can fail although the store is correct.
//
// A server has to run on a clock that agrees with the one of this machine, because the store
// goes by its own clock when a job is due, and the suite by the one here. Do not call Run in
// a bubble of testing/synctest, which allows no subtests.
//
// What a store need not have is checked if it is there, and otherwise skipped with a message:
// [exyron.Pauser], [exyron.Waiter], [exyron.CompleteClaimer], [exyron.JobWaiter] and [Spoiler].
func Run(t *testing.T, newStore func(t *testing.T) exyron.Storage) {
	t.Helper()
	for _, p := range promises() {
		t.Run(p.name, func(t *testing.T) {
			t.Parallel()
			p.check(t, newStore(t), patience)
		})
	}
}

// Spoiler is for a store under test whose stored jobs can become unreadable, for example
// because another program wrote them. Wrap the store and add this method to have it checked
// that such a job does not stop the others.
type Spoiler interface {
	// Spoil breaks the stored payload of a job, so that it is no longer valid JSON.
	Spoil(ctx context.Context, id string) error
}

// patience is how long to wait for something that has to happen soon. A store that works
// needs a small part of it.
const patience = 15 * time.Second

// promise is one thing that a store has to do.
type promise struct {
	name string
	text string
	test func(c *check)
}

func promises() []promise {
	return slices.Concat(jobPromises(), claimPromises(), outcomePromises(), keeperPromises(), callPromises(), pausePromises(), waitPromises(),
		chainPromises(), jobWaitPromises())
}

func (p promise) check(t testing.TB, store exyron.Storage, patience time.Duration) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 4*patience)
	t.Cleanup(func() {
		cancel()
		if err := store.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	})
	p.test(&check{
		TB: t, ctx: ctx, store: store, patience: patience,
		promise: p.text, queue: "storagetest " + ulid.New(),
	})
}

// check is a promise that is being checked. Its queue is empty at the start.
type check struct {
	testing.TB
	ctx      context.Context
	store    exyron.Storage
	patience time.Duration
	promise  string
	queue    string
}

// broken reports that the promise was broken, and how. The test goes on.
func (c *check) broken(format string, args ...any) {
	c.Helper()
	c.Errorf("the store broke a promise: %s\n%s", c.promise, fmt.Sprintf(format, args...))
}

// stop is like broken, but ends the test.
func (c *check) stop(format string, args ...any) {
	c.Helper()
	c.broken(format, args...)
	c.FailNow()
}

// ok ends the test if a call that must work returned an error.
func (c *check) ok(err error, call string) {
	c.Helper()
	if err != nil {
		c.stop("%s returned an error: %v", call, err)
	}
}

// is reports an error that is not the one that was promised.
func (c *check) is(err, want error, call string) {
	c.Helper()
	if !errors.Is(err, want) {
		c.broken("%s returned the error %v, want one that is %q", call, err, want)
	}
}

// job returns a new job for the queue of this check, which was not added yet.
func (c *check) job() *exyron.Job {
	job := exyron.NewJob("work", json.RawMessage(`{"n":1}`))
	job.Queue = c.queue
	return job
}

// jobs returns new jobs, each created a millisecond after the one before it, because a store may
// take that for the time of arrival.
func (c *check) jobs(n int) []*exyron.Job {
	jobs := make([]*exyron.Job, n)
	for i := range jobs {
		jobs[i] = c.job()
		jobs[i].CreatedAt = jobs[i].CreatedAt.Add(time.Duration(i-n) * time.Millisecond)
	}
	return jobs
}

func (c *check) add(jobs ...*exyron.Job) {
	c.Helper()
	c.ok(c.store.Enqueue(c.ctx, jobs...), "Enqueue")
}

// claim claims from the queue of this check.
func (c *check) claim(limit int) []exyron.Claim {
	c.Helper()
	claims, err := c.store.Claim(c.ctx, c.queue, limit)
	c.ok(err, "Claim")
	return claims
}

// held returns a claim on a new job.
func (c *check) held() exyron.Claim {
	c.Helper()
	c.add(c.job())
	return c.claimOne()
}

func (c *check) claimOne() exyron.Claim {
	c.Helper()
	claims := c.claim(1)
	if len(claims) != 1 {
		c.stop("Claim returned %d jobs, want the one that is ready", len(claims))
	}
	return claims[0]
}

func (c *check) read(id string) *exyron.Job {
	c.Helper()
	job, err := c.store.Job(c.ctx, id)
	c.ok(err, "Job")
	return job
}

// again asks for another run, after a delay if there is one.
func (c *check) again(claim exyron.Claim, delay time.Duration) {
	c.Helper()
	c.ok(c.store.Fail(c.ctx, claim, exyron.Failure{Status: exyron.StatusPending, Delay: delay}), "Fail")
}

// until tries something again and again until it reports true.
func (c *check) until(what string, done func() bool) {
	c.Helper()
	for limit := time.Now().Add(c.patience); !done(); time.Sleep(2 * time.Millisecond) {
		if time.Now().After(limit) {
			c.stop("%v later there is still not: %s", c.patience, what)
		}
	}
}

// promoteAndClaim promotes jobs until one from the queue of this check can be claimed.
func (c *check) promoteAndClaim() exyron.Claim {
	c.Helper()
	var claims []exyron.Claim
	c.until("a job to claim after Promote", func() bool {
		_, _, err := c.store.Promote(c.ctx, 100)
		c.ok(err, "Promote")
		claims = c.claim(1)
		return len(claims) > 0
	})
	return claims[0]
}

func (c *check) pauser() exyron.Pauser {
	c.Helper()
	pauser, ok := c.store.(exyron.Pauser)
	if !ok {
		c.Skip("skipped: this store is not an exyron.Pauser")
	}
	return pauser
}

func (c *check) waiter() exyron.Waiter {
	c.Helper()
	waiter, ok := c.store.(exyron.Waiter)
	if !ok {
		c.Skip("skipped: this store is not an exyron.Waiter")
	}
	return waiter
}

func (c *check) jobWaiter() exyron.JobWaiter {
	c.Helper()
	waiter, ok := c.store.(exyron.JobWaiter)
	if !ok {
		c.Skip("skipped: this store is not an exyron.JobWaiter")
	}
	return waiter
}

// ids returns the ids of claimed jobs, in their order.
func ids(claims []exyron.Claim) []string {
	list := make([]string, len(claims))
	for i, claim := range claims {
		list[i] = claim.Job.ID
	}
	return list
}

func idsOf(jobs ...*exyron.Job) []string {
	list := make([]string, len(jobs))
	for i, job := range jobs {
		list[i] = job.ID
	}
	return list
}

// sameIDs reports whether two lists hold the same ids, in any order.
func sameIDs(a, b []string) bool {
	return slices.Equal(slices.Sorted(slices.Values(a)), slices.Sorted(slices.Values(b)))
}

// differences returns how two jobs differ, one field on each line. JSON is compared by its
// value. Without a difference it returns empty text.
func differences(got, want *exyron.Job) string {
	var text strings.Builder
	a, b := fields(got), fields(want)
	for i := range a {
		if a[i].value != b[i].value {
			fmt.Fprintf(&text, "%s is %s, want %s\n", a[i].name, a[i].value, b[i].value)
		}
	}
	return text.String()
}

type jobField struct{ name, value string }

func fields(job *exyron.Job) []jobField {
	v := reflect.ValueOf(*job)
	list := make([]jobField, v.NumField())
	for i := range list {
		list[i] = jobField{v.Type().Field(i).Name, show(v.Field(i).Interface())}
	}
	return list
}

func show(value any) string {
	const unset = "not set"
	switch x := value.(type) {
	case json.RawMessage:
		var parsed any
		if x == nil {
			return unset
		}
		if err := json.Unmarshal(x, &parsed); err != nil {
			return fmt.Sprintf("%q, which is not valid JSON", string(x))
		}
		sorted, err := json.Marshal(parsed)
		return cmp.Or(string(sorted), fmt.Sprint(err))
	case time.Time:
		if x.IsZero() {
			return unset
		}
		return x.UTC().Format(time.RFC3339Nano)
	case *exyron.JobError:
		if x == nil {
			return unset
		}
		return fmt.Sprintf("{message %q, code %s, stack %s, category %s, retryable %t}",
			x.Message, show(x.Code), show(x.Stack), show(x.Category), x.Retryable)
	case string, exyron.Status, exyron.Backoff:
		return fmt.Sprintf("%q", x)
	}
	if v := reflect.ValueOf(value); v.Kind() == reflect.Pointer {
		if v.IsNil() {
			return unset
		}
		return show(v.Elem().Interface())
	}
	return fmt.Sprint(value)
}

// scribble changes everything that a job points to.
func scribble(job *exyron.Job) {
	if job.Error != nil {
		scribbleOn(reflect.ValueOf(job.Error).Elem())
	}
	scribbleOn(reflect.ValueOf(job).Elem())
}

func scribbleOn(v reflect.Value) {
	for i := range v.NumField() {
		field := v.Field(i)
		if raw, ok := field.Interface().(json.RawMessage); ok {
			for j := range raw {
				raw[j] = 'x'
			}
		} else if field.Kind() == reflect.Pointer && !field.IsNil() {
			field.Elem().SetZero()
		}
	}
}
