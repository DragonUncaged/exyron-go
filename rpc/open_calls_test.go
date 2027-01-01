package rpc

import (
	"context"
	"errors"
	"testing"
)

func TestCalls(t *testing.T) {
	waiting := newCalls(2)
	type call struct {
		ctx   context.Context
		leave func()
	}
	enter := func() (call, error) {
		ctx, cancel := context.WithCancelCause(t.Context())
		t.Cleanup(func() { cancel(nil) })
		leave, err := waiting.enter(cancel)
		return call{ctx: ctx, leave: leave}, err
	}

	first, err := enter()
	if err != nil {
		t.Fatal(err)
	}
	second, err := enter()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := enter(); !errors.Is(err, errFull) || waiting.count() != 2 {
		t.Errorf("a third call got %v, and %d calls are in", err, waiting.count())
	}
	first.leave()
	first.leave() // Leaving twice takes no other call out.
	third, err := enter()
	if err != nil || waiting.count() != 2 {
		t.Fatalf("after one call left, the next got %v, and %d calls are in", err, waiting.count())
	}

	waiting.stop()
	for name, c := range map[string]call{"second": second, "third": third} {
		if cause := context.Cause(c.ctx); !errors.Is(cause, errStopping) {
			t.Errorf("the %s call was ended with %v", name, cause)
		}
	}
	if first.ctx.Err() != nil {
		t.Error("a call that had left was ended")
	}
	if _, err := enter(); !errors.Is(err, errStopping) {
		t.Errorf("after the stop a call got %v", err)
	}
	second.leave()
	third.leave()
	if waiting.count() != 0 {
		t.Errorf("%d calls are left", waiting.count())
	}
}

func TestCallsWithoutLimit(t *testing.T) {
	streams := newCalls(0)
	for range 100 {
		_, cancel := context.WithCancelCause(t.Context())
		t.Cleanup(func() { cancel(nil) })
		if _, err := streams.enter(cancel); err != nil {
			t.Fatal(err)
		}
	}
	if streams.count() != 100 {
		t.Errorf("%d calls are in, want 100", streams.count())
	}
}
