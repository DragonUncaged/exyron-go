package redisstore

import (
	"strconv"
	"testing"
)

func TestNamesAreKeptForSomeQueues(t *testing.T) {
	n := newNames("p:")
	first := n.of("work")
	if n.of("work") != first {
		t.Error("the names of a queue were made twice")
	}
	for i := range 3 * queuesKept {
		queue := strconv.Itoa(i)
		if got, want := n.of(queue).ready, "p:"+queue+":ready"; got != want {
			t.Fatalf("the name is %q, want %q", got, want)
		}
	}
	if len(n.queued) > queuesKept {
		t.Errorf("the names of %d queues are kept", len(n.queued))
	}
	if got := n.of("work").ready; got != first.ready {
		t.Errorf("the name is %q now, and was %q", got, first.ready)
	}
}
