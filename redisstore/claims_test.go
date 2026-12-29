package redisstore

import (
	"slices"
	"strings"
	"testing"

	exyron "github.com/DragonUncaged/exyron-go"
)

// A claim that names another queue than the one of its job is one that the caller does not have,
// and no key of the queue that it names is written. The scripts would write there, since they take
// the queue as it is given. Complete, Fail and CompleteAndClaim do not use the queue of a claim:
// they end the job in the queue that it is stored with.
func TestClaimThatNamesAnotherQueue(t *testing.T) {
	a := newArea(t)
	store := a.open("")
	ctx := t.Context()
	a.add(store)
	a.add(store)
	held, err := store.Claim(ctx, "work", 2)
	if a.ok(err); len(held) != 2 {
		t.Fatalf("Claim returned %d jobs, want 2", len(held))
	}
	elsewhere := func(claim exyron.Claim) exyron.Claim {
		return exyron.Claim{Job: &exyron.Job{ID: claim.Job.ID, Queue: "other"}, Token: claim.Token}
	}
	wrong := []exyron.Claim{elsewhere(held[0]), elsewhere(held[1])}
	before := a.keys()

	lost, err := store.Confirm(ctx, wrong)
	if want := []string{held[0].Job.ID, held[1].Job.ID}; err != nil || !slices.Equal(lost, want) {
		t.Errorf("Confirm returned %q, %v, want both jobs lost, %q", lost, err, want)
	}
	for _, count := range []bool{false, true} {
		if released, err := store.Release(ctx, wrong, count); err != nil || len(released) > 0 {
			t.Errorf("Release, counting an attempt: %t, returned %q, %v, want none", count, released, err)
		}
	}
	if after := a.keys(); !slices.Equal(before, after) {
		t.Errorf("the calls changed the keys from %q to %q", before, after)
	}
	for _, claim := range held {
		if got := a.read(store, claim.Job.ID); got.Status != exyron.StatusActive || got.Attempt != 1 {
			t.Errorf("the job is %q in attempt %d, want it active in attempt 1", got.Status, got.Attempt)
		}
		if _, err := a.do("ZSCORE", a.prefix+":work:active", claim.Job.ID).AsFloat64(); err != nil {
			t.Errorf("the job is not among the active ones of its own queue: %v", err)
		}
	}
	// The claims as they were handed out still hold, and one mixed in with the others is told apart.
	if lost, err := store.Confirm(ctx, []exyron.Claim{held[0], wrong[1]}); err != nil || !slices.Equal(lost, []string{held[1].Job.ID}) {
		t.Errorf("Confirm of one real claim and one that names another queue returned %q, %v", lost, err)
	}
	if lost, err := store.Confirm(ctx, held); err != nil || len(lost) > 0 {
		t.Errorf("Confirm of the claims as they were handed out returned %q, %v", lost, err)
	}

	a.ok(store.Complete(ctx, wrong[0], nil))
	a.ok(store.Fail(ctx, wrong[1], exyron.Failure{Status: exyron.StatusPending}))
	if got := a.read(store, held[0].Job.ID).Status; got != exyron.StatusCompleted {
		t.Errorf("after Complete the job is %q", got)
	}
	again := a.claim(store)
	if again.Job.ID != held[1].Job.ID || again.Job.Attempt != 2 {
		t.Errorf("after Fail the job %q was claimed for attempt %d, want %q for attempt 2", again.Job.ID, again.Job.Attempt, held[1].Job.ID)
	}
	if next, err := store.CompleteAndClaim(ctx, elsewhere(again), nil, "work"); err != nil || next != nil {
		t.Errorf("CompleteAndClaim returned %v, %v", next, err)
	}
	if got := a.read(store, again.Job.ID).Status; got != exyron.StatusCompleted {
		t.Errorf("after CompleteAndClaim the job is %q", got)
	}
	for _, name := range a.keys() {
		if strings.HasPrefix(name, a.prefix+":other:") {
			t.Errorf("there is the key %q of the queue that the claims named", name)
		}
	}
}
