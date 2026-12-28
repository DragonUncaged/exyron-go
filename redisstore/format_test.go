package redisstore

import (
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	exyron "github.com/DragonUncaged/exyron-go"
)

// every changes how often the marker is read again.
func every(d time.Duration) Option { return func(s *settings) { s.formatEvery = d } }

func (a area) marker() string {
	a.Helper()
	text, err := a.do("GET", a.prefix+":format").ToString()
	a.ok(err)
	return text
}

func TestFormatOfNewStore(t *testing.T) {
	a := newArea(t)
	a.open("")
	if got := a.marker(); got != `{"major":1,"minor":0}` {
		t.Errorf("the marker is %s", got)
	}
}

func TestFormatOfLaterMinorVersion(t *testing.T) {
	a := newArea(t)
	const later = `{ "minor": 7, "major": 1, "more": true }`
	a.do("SET", a.prefix+":format", later)
	a.add(a.open(""))
	if got := a.marker(); got != later {
		t.Errorf("the marker is %s", got)
	}
}

func TestFormatThatIsRefused(t *testing.T) {
	for marker, want := range map[string]string{
		`{"major":2,"minor":3}`:   "it holds version 2.3, and this program knows version 1.0",
		`{"major":0,"minor":9}`:   "it holds version 0.9, and this program knows version 1.0",
		`{"major":1.5,"minor":0}`: "cannot be read",
		`{"major":1,"minor":0.5}`: "cannot be read",
		`{"major":"1","minor":0}`: "cannot be read",
		`{"Major":1,"minor":0}`:   "cannot be read",
		`{"major":1}`:             "cannot be read",
		`null`:                    "cannot be read",
		`[1,0]`:                   "cannot be read",
		`1.0`:                     "cannot be read",
		``:                        "cannot be read",
	} {
		t.Run(marker, func(t *testing.T) {
			a := newArea(t)
			a.do("SET", a.prefix+":format", marker)
			_, err := Open(t.Context(), a.url, KeyPrefix(a.prefix))
			a.is(err, exyron.ErrFormatMismatch)
			if text := err.Error(); !strings.Contains(text, want) || !strings.Contains(text, "version 1.0") {
				t.Errorf("the error is %q, want one with %q", text, want)
			}
			if got := a.marker(); got != marker {
				t.Errorf("the marker was changed to %s", got)
			}
			if keys := a.keys(); len(keys) != 1 {
				t.Errorf("the refused store has the keys %q", keys)
			}
		})
	}
	t.Run("a list", func(t *testing.T) {
		a := newArea(t)
		a.do("RPUSH", a.prefix+":format", "1")
		_, err := Open(t.Context(), a.url, KeyPrefix(a.prefix))
		a.is(err, exyron.ErrFormatMismatch)
	})
}

// Another program upgrades the store while this one uses it.
func TestFormatThatChanges(t *testing.T) {
	a := newArea(t)
	store := a.open("", every(10*time.Millisecond))
	var held []exyron.Claim
	for range 5 {
		a.add(store)
		held = append(held, a.claim(store))
	}
	waiting := a.add(store)
	a.do("SET", a.prefix+":format", `{"major":2,"minor":0}`)
	ctx := t.Context()
	until(t, "the change is noticed", func() bool {
		_, err := store.Paused(ctx, "work")
		return errors.Is(err, exyron.ErrFormatMismatch)
	})

	before := a.keys()
	for name, call := range map[string]func() error{
		"Enqueue": func() error { return store.Enqueue(ctx, newJob()) },
		"Claim":   func() error { _, err := store.Claim(ctx, "work", 1); return err },
		"Recover": func() error { _, err := store.Recover(ctx, "work", 0); return err },
		"Promote": func() error { _, _, err := store.Promote(ctx, 1); return err },
		"Pause":   func() error { _, err := store.Pause(ctx, "work"); return err },
		"Resume":  func() error { _, err := store.Resume(ctx, "work"); return err },
		"Paused":  func() error { _, err := store.Paused(ctx, "work"); return err },
	} {
		t.Log(name)
		a.is(call(), exyron.ErrFormatMismatch)
	}
	if after := a.keys(); !slices.Equal(before, after) {
		t.Errorf("the refused calls changed the keys from %q to %q", before, after)
	}
	if got := a.read(store, waiting.ID).Status; got != exyron.StatusPending {
		t.Errorf("the job that waited is %q", got)
	}

	if lost, err := store.Confirm(ctx, held); err != nil || len(lost) > 0 {
		t.Errorf("Confirm returned %q, %v", lost, err)
	}
	a.ok(store.Complete(ctx, held[0], nil))
	a.ok(store.Fail(ctx, held[1], exyron.Failure{Status: exyron.StatusDead}))
	if next, err := store.CompleteAndClaim(ctx, held[4], nil, "work"); err != nil || next != nil {
		t.Errorf("CompleteAndClaim returned %v, %v", next, err)
	}
	if got := a.read(store, held[4].Job.ID).Status; got != exyron.StatusCompleted {
		t.Errorf("after CompleteAndClaim the job is %q", got)
	}
	if ids, err := store.Release(ctx, held[2:4], false); err != nil || len(ids) != 2 {
		t.Errorf("Release returned %q, %v", ids, err)
	}
}

// A claim that was under way when the version changed hands its jobs back.
func TestFormatThatChangesDuringClaim(t *testing.T) {
	a := newArea(t)
	store := a.open("")
	job := a.add(store)
	p := newProxy(t, a.url)
	slow := a.open(p.url, every(10*time.Millisecond))
	arrived, release := p.hold("EVALSHA")
	claimed := make(chan error, 1)
	go func() {
		_, err := slow.Claim(t.Context(), "work", 1)
		claimed <- err
	}()
	<-arrived
	// The connection is held up, so the store cannot read this from Redis yet.
	slow.mu.Lock()
	slow.mismatch = exyron.ErrFormatMismatch
	slow.mu.Unlock()
	release()
	a.is(<-claimed, exyron.ErrFormatMismatch)
	if got := a.read(store, job.ID).Status; got != exyron.StatusPending {
		t.Errorf("the job is %q", got)
	}
	if got := a.claim(store).Job.ID; got != job.ID {
		t.Errorf("Claim returned %q", got)
	}
}

func TestFormatMarkerThatIsGone(t *testing.T) {
	a := newArea(t)
	store := a.open("", every(10*time.Millisecond))
	a.do("DEL", a.prefix+":format")
	until(t, "the marker is written again", func() bool {
		n, err := a.do("EXISTS", a.prefix+":format").ToInt64()
		a.ok(err)
		return n == 1
	})
	a.add(store)
}

// When the marker cannot be read, nothing changes until a turn that works.
func TestFormatThatCannotBeReadForAWhile(t *testing.T) {
	a := newArea(t)
	p := newProxy(t, a.url)
	store := a.open(p.url, every(10*time.Millisecond))
	p.silent.Store(true)
	p.drop()
	time.Sleep(50 * time.Millisecond)
	p.silent.Store(false)
	p.drop()
	until(t, "the store works again", func() bool { return store.Enqueue(t.Context(), newJob()) == nil })
	a.do("SET", a.prefix+":format", `{"major":2,"minor":0}`)
	until(t, "the change is noticed", func() bool {
		_, err := store.Paused(t.Context(), "work")
		return errors.Is(err, exyron.ErrFormatMismatch)
	})
}
