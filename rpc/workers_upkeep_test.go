package rpc

import (
	"context"
	"testing"
	"time"

	"github.com/DragonUncaged/exyron-go"
	"github.com/DragonUncaged/exyron-go/memstore"
)

// keeping starts a keeper on a store in memory, with times that a test can wait for. It ends
// with the test.
func keeping(t *testing.T, change func(*keeper)) (*keeper, *memstore.Store, *reported) {
	t.Helper()
	leaks(t)
	store := memstore.New()
	seen := &reported{}
	k := newKeeper(store, seen.add, DefaultMaxWorkerQueues)
	k.promoteEvery, k.recoverEvery, k.recoverAfter = 20*time.Millisecond, 20*time.Millisecond, 500*time.Millisecond
	if change != nil {
		change(k)
	}
	ctx, cancel := context.WithCancel(context.Background())
	waits := &pending{}
	k.start(ctx, waits)
	t.Cleanup(func() {
		cancel()
		select {
		case <-waits.done():
		case <-time.After(10 * time.Second):
			t.Error("the regular work did not end with its context")
		}
		_ = store.Close()
	})
	return k, store, seen
}

// put adds a job to a store, and returns its ID.
func put(t *testing.T, store exyron.Storage, queue string, change func(*exyron.Job)) string {
	t.Helper()
	job := exyron.NewJob("send", []byte(`null`))
	job.Queue = queue
	if change != nil {
		change(job)
	}
	if err := store.Enqueue(t.Context(), job); err != nil {
		t.Fatal(err)
	}
	return job.ID
}

// statusIn returns the status of a job in a store.
func statusIn(t *testing.T, store exyron.Storage, id string) exyron.Status {
	t.Helper()
	job, err := store.Job(t.Context(), id)
	if err != nil {
		t.Fatal(err)
	}
	return job.Status
}

// The keeper moves a job to its queue when it is due, whatever the queue: no worker has to have
// called for it.
func TestKeeperPromotes(t *testing.T) {
	_, store, seen := keeping(t, nil)
	id := put(t, store, "mail", func(job *exyron.Job) { job.RunAt = time.Now().Add(150 * time.Millisecond) })
	if got := statusIn(t, store, id); got != exyron.StatusScheduled {
		t.Fatalf("a job that is not due yet is %s", got)
	}
	waitFor(t, "the job that is due is in its queue", func() bool { return statusIn(t, store, id) == exyron.StatusPending })
	claims, err := store.Claim(t.Context(), "mail", 1)
	if err != nil || len(claims) != 1 || claims[0].Job.ID != id {
		t.Errorf("the job that was due is claimed as %v, %v", claims, err)
	}
	if seen.count() != 0 {
		t.Errorf("the keeper reported %d errors", seen.count())
	}
}

// The keeper puts back the jobs whose claims nobody confirms, for the queues that it was told of
// and for no other.
func TestKeeperRecovers(t *testing.T) {
	k, store, seen := keeping(t, nil)
	mine, other := put(t, store, "mail", nil), put(t, store, "bills", nil)
	for _, queue := range []string{"mail", "bills"} {
		if claims, err := store.Claim(t.Context(), queue, 1); err != nil || len(claims) != 1 {
			t.Fatalf("the job of %s is claimed as %v, %v", queue, claims, err)
		}
	}
	// Nobody has called for a queue yet, so both jobs stay with the workers that are gone.
	time.Sleep(700 * time.Millisecond)
	if a, b := statusIn(t, store, mine), statusIn(t, store, other); a != exyron.StatusActive || b != exyron.StatusActive {
		t.Fatalf("without a call for their queues the jobs are %s and %s", a, b)
	}

	k.keep("mail")
	waitFor(t, "the job of the queue that is kept is back", func() bool { return statusIn(t, store, mine) == exyron.StatusPending })
	if got := statusIn(t, store, other); got != exyron.StatusActive {
		t.Errorf("the job of a queue that no worker called for is %s", got)
	}
	job, err := store.Job(t.Context(), mine)
	if err != nil || job.Attempt != 1 {
		t.Errorf("the job that was put back is %+v, %v, want it with no attempt counted", job, err)
	}

	// A claim that is confirmed in time stays.
	claims, err := store.Claim(t.Context(), "mail", 1)
	if err != nil || len(claims) != 1 {
		t.Fatalf("the job that was put back is claimed as %v, %v", claims, err)
	}
	for range 15 {
		time.Sleep(50 * time.Millisecond)
		if lost, err := store.Confirm(t.Context(), claims); err != nil || len(lost) != 0 {
			t.Fatalf("a claim that is confirmed every 50ms is lost: %v, %v", lost, err)
		}
	}
	if got := statusIn(t, store, mine); got != exyron.StatusActive {
		t.Errorf("a job whose claim is confirmed is %s", got)
	}
	if seen.count() != 0 {
		t.Errorf("the keeper reported %d errors", seen.count())
	}
}

// A queue for which no worker calls any more is forgotten, and one that workers call for is not.
func TestKeeperForgets(t *testing.T) {
	k, _, _ := keeping(t, func(k *keeper) { k.forgetAfter = 150 * time.Millisecond })
	k.keep("mail")
	k.keep("bills")
	if k.count() != 2 {
		t.Fatalf("the keeper looks after %d queues, want two", k.count())
	}
	for deadline := time.Now().Add(10 * time.Second); k.count() != 1; time.Sleep(20 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("the keeper still looks after %d queues", k.count())
		}
		k.keep("mail")
	}
	k.mu.Lock()
	_, still := k.queues["mail"]
	k.mu.Unlock()
	if !still {
		t.Error("the keeper forgot the queue that workers call for")
	}
}

// The keeper looks after no more queues than it may, and goes on with those that it has.
func TestKeeperLimit(t *testing.T) {
	k, _, _ := keeping(t, func(k *keeper) { k.limit = 2 })
	if !k.keep("mail") || !k.keep("bills") {
		t.Fatal("the keeper did not take two queues, though it may look after two")
	}
	if k.keep("news") {
		t.Error("the keeper took a third queue, though it may look after two")
	}
	if !k.keep("mail") || !k.keep("bills") {
		t.Error("at its limit the keeper refused a queue that it looks after")
	}
	if k.count() != 2 {
		t.Errorf("the keeper looks after %d queues, want two", k.count())
	}
}

// When the store is closed, the regular work ends and says why.
func TestKeeperEndsWithTheStore(t *testing.T) {
	k, store, seen := keeping(t, nil)
	k.keep("mail")
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	k.keep("bills") // wakes the part that puts jobs back
	waitFor(t, "both parts of the regular work say that the store is closed", func() bool { return seen.count() >= 2 })
	if !seen.has(exyron.ErrStoreClosed) {
		t.Error("the keeper did not report that the store is closed")
	}
	time.Sleep(100 * time.Millisecond)
	if n := seen.count(); n != 2 {
		t.Errorf("the keeper reported %d errors, want one for each of its two parts", n)
	}
}

func TestPauses(t *testing.T) {
	var p pauses
	want := []time.Duration{100 * time.Millisecond, 200 * time.Millisecond, 400 * time.Millisecond, 800 * time.Millisecond, 1600 * time.Millisecond, 3200 * time.Millisecond, 5 * time.Second, 5 * time.Second}
	for i, w := range want {
		if got := p.next(); got != w {
			t.Errorf("pause %d is %v, want %v", i+1, got, w)
		}
	}
}

func TestPending(t *testing.T) {
	var p pending
	select {
	case <-p.done():
	default:
		t.Fatal("with nothing counted, done is not closed")
	}
	p.begin()
	p.begin()
	done := p.done()
	p.end()
	select {
	case <-done:
		t.Fatal("done is closed while one is still counted")
	default:
	}
	p.end()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("done is not closed after the last one ended")
	}
	select {
	case <-p.done():
	default:
		t.Fatal("done is not closed again once nothing is counted")
	}
}
