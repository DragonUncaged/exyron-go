package redisstore

import (
	"encoding/json"
	"testing"

	exyron "github.com/DragonUncaged/exyron-go"
)

// ends checks that a job was completed with this result.
func (a area) ends(store *Store, id, result string) {
	a.Helper()
	if got := a.read(store, id); got.Status != exyron.StatusCompleted || string(got.Result) != result {
		a.Errorf("the job is %q with the result %s", got.Status, got.Result)
	}
}

// The job is completed in any case. The next one is claimed only if Redis ran the script, and then
// nobody knows of it.
func TestCutCompleteAndClaim(t *testing.T) {
	eachCut(t, func(t *testing.T, l lossy, ran bool) {
		job := l.add(l.direct)
		claim := l.claim(l.direct)
		waiting := l.add(l.direct)
		chain := func() (*exyron.Claim, error) {
			return l.store.CompleteAndClaim(t.Context(), claim, json.RawMessage("7"), "work")
		}
		l.ok(l.during("EVALSHA", ran, func() error {
			next, err := chain()
			if next != nil {
				t.Errorf("CompleteAndClaim returned the job %q", next.Job.ID)
			}
			return err
		}))
		l.ends(l.direct, job.ID, "7")
		recovered, err := l.direct.Recover(t.Context(), "work", 0)
		if l.ok(err); (len(recovered) == 1) != ran {
			t.Errorf("the jobs %q were recovered", recovered)
		}
		// Without a lost connection, the same answer of the script is about another call.
		_, err = chain()
		l.is(err, exyron.ErrClaimLost)
		if got := l.claim(l.direct).Job; got.ID != waiting.ID || got.Attempt != 1 {
			t.Errorf("then the job %q was claimed for attempt %d", got.ID, got.Attempt)
		}
	})
}

// A claim that was lost to somebody else stays lost.
func TestCutCompleteAndClaimOfLostClaim(t *testing.T) {
	eachCut(t, func(t *testing.T, l lossy, ran bool) {
		l.add(l.direct)
		old := l.claim(l.direct)
		_, err := l.direct.Recover(t.Context(), "work", 0)
		l.ok(err)
		held := l.claim(l.direct)
		waiting := l.add(l.direct)
		l.is(l.during("EVALSHA", ran, func() error {
			_, err := l.store.CompleteAndClaim(t.Context(), old, nil, "work")
			return err
		}), exyron.ErrClaimLost)
		if got := l.claim(l.direct).Job.ID; got != waiting.ID {
			t.Errorf("then the job %q was claimed, want the one that waited", got)
		}
		l.ok(l.direct.Complete(t.Context(), held, nil))
	})
}

// The answer with the next job arrives when the store may not claim any more.
func TestNextJobThatComesTooLate(t *testing.T) {
	for name, set := range map[string]func(s *Store, over bool){
		"another version": func(s *Store, over bool) {
			s.mismatch = nil
			if over {
				s.mismatch = exyron.ErrFormatMismatch
			}
		},
		"closed": func(s *Store, over bool) { s.closed = over },
	} {
		t.Run(name, func(t *testing.T) {
			a := newArea(t)
			a.loadAll()
			direct := a.open("")
			job := a.add(direct)
			claim := a.claim(direct)
			waiting := a.add(direct)
			p := newProxy(t, a.url)
			store := a.open(p.url)
			change := func(over bool) {
				store.mu.Lock()
				defer store.mu.Unlock()
				set(store, over)
			}
			arrived, release := p.hold("EVALSHA")
			defer release()
			type answer struct {
				next *exyron.Claim
				err  error
			}
			answers := make(chan answer, 1)
			go func() {
				next, err := store.CompleteAndClaim(t.Context(), claim, json.RawMessage("7"), "work")
				answers <- answer{next, err}
			}()
			<-arrived
			change(true)
			release()
			got := <-answers
			change(false) // so that it can be closed
			if got.err != nil || got.next != nil {
				t.Errorf("CompleteAndClaim returned %v and the error %v", got.next, got.err)
			}
			a.ends(direct, job.ID, "7")
			if got := a.claim(direct).Job; got.ID != waiting.ID || got.Attempt != 1 {
				t.Errorf("then the job %q was claimed for attempt %d", got.ID, got.Attempt)
			}
		})
	}
}

// What is wrong with the next job does not keep this one from being completed.
func TestNextJobOfAnotherType(t *testing.T) {
	a := newArea(t)
	store := a.open("")
	job := a.add(store)
	claim := a.claim(store)
	a.do("SET", store.names.job("broken"), "no hash")
	a.do("RPUSH", store.names.of("work").ready, "broken")
	next, err := store.CompleteAndClaim(t.Context(), claim, json.RawMessage("7"), "work")
	if a.ok(err); next != nil {
		t.Errorf("CompleteAndClaim returned the job %q", next.Job.ID)
	}
	a.ends(store, job.ID, "7")
}

// If Redis refuses the completion itself, that is the error, and nothing is claimed.
func TestRefusedCompletion(t *testing.T) {
	a := newArea(t)
	store := a.open("")
	job := a.add(store)
	claim := a.claim(store)
	other := newJob()
	other.Queue = "other"
	a.ok(store.Enqueue(t.Context(), other))
	a.do("DEL", store.names.of("work").active)
	a.do("SET", store.names.of("work").active, "no sorted set")
	next, err := store.CompleteAndClaim(t.Context(), claim, nil, "other")
	if err == nil || next != nil {
		t.Errorf("CompleteAndClaim returned %v and the error %v", next, err)
	}
	if got := a.read(store, job.ID).Status; got != exyron.StatusActive {
		t.Errorf("the job is %q", got)
	}
	if got := a.read(store, other.ID).Status; got != exyron.StatusPending {
		t.Errorf("the job of the other queue is %q", got)
	}
}
