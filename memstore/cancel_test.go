package memstore

import (
	"context"
	"errors"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	exyron "github.com/DragonUncaged/exyron-go"
)

type observedContext struct {
	context.Context
	checked chan struct{}
}

func (c *observedContext) Err() error {
	err := c.Context.Err()
	if c.checked != nil {
		close(c.checked)
		c.checked = nil
	}
	return err
}

type claimResult struct {
	claims []exyron.Claim
	err    error
}

func TestClaimChecksCancellationAfterLock(t *testing.T) {
	s := New()
	t.Cleanup(func() { _ = s.Close() })
	job := exyron.NewJob("work", []byte("null"))
	if err := s.Enqueue(t.Context(), job); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	checked := make(chan struct{})
	observed := &observedContext{Context: ctx, checked: checked}
	result := make(chan claimResult, 1)

	s.mu.Lock()
	unlock := sync.OnceFunc(s.mu.Unlock)
	defer unlock()
	go func() {
		claims, err := s.Claim(observed, job.Queue, 1)
		result <- claimResult{claims, err}
	}()
	select {
	case <-checked:
	case <-time.After(10 * time.Second):
		t.Fatal("Claim does not look at its context before it waits for the lock")
	}
	cancel()
	unlock()

	got := <-result
	if !errors.Is(got.err, context.Canceled) || len(got.claims) != 0 {
		t.Fatalf("canceled Claim returned %v, %v", got.claims, got.err)
	}
	claims, err := s.Claim(t.Context(), job.Queue, 1)
	if err != nil || len(claims) != 1 || claims[0].Job.ID != job.ID {
		t.Fatalf("next Claim returned %v, %v, want job %s", claims, err, job.ID)
	}
}

func TestCanceledClaimWaitDoesNotWaitForLock(t *testing.T) {
	s := New()
	defer func() { _ = s.Close() }()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	result := make(chan claimResult, 1)

	s.mu.Lock()
	defer s.mu.Unlock()
	go func() {
		claims, err := s.ClaimWait(ctx, "work", 1)
		result <- claimResult{claims, err}
	}()
	select {
	case got := <-result:
		if !errors.Is(got.err, context.Canceled) || len(got.claims) != 0 {
			t.Fatalf("canceled ClaimWait returned %v, %v", got.claims, got.err)
		}
	case <-time.After(time.Second):
		t.Fatal("canceled ClaimWait is waiting for the lock")
	}
}

func TestClaimWaitPassesWakeupOnCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := New()
		defer func() { _ = s.Close() }()
		job := exyron.NewJob("work", []byte("null"))
		if _, err := s.Pause(t.Context(), job.Queue); err != nil {
			t.Fatal(err)
		}
		if err := s.Enqueue(t.Context(), job); err != nil {
			t.Fatal(err)
		}
		wait := func(ctx context.Context) <-chan claimResult {
			result := make(chan claimResult, 1)
			go func() {
				claims, err := s.ClaimWait(ctx, job.Queue, 1)
				result <- claimResult{claims, err}
			}()
			synctest.Wait()
			return result
		}
		ctx, cancel := context.WithCancel(t.Context())
		first := wait(ctx)
		second := wait(t.Context())

		s.mu.Lock()
		q := s.queues[job.Queue]
		q.paused = false
		q.wake()
		cancel()
		s.mu.Unlock()

		if got := <-first; !errors.Is(got.err, context.Canceled) || len(got.claims) != 0 {
			t.Fatalf("canceled ClaimWait returned %v, %v", got.claims, got.err)
		}
		synctest.Wait()
		select {
		case got := <-second:
			if got.err != nil || len(got.claims) != 1 || got.claims[0].Job.ID != job.ID {
				t.Fatalf("next ClaimWait returned %v, %v, want job %s", got.claims, got.err, job.ID)
			}
		default:
			t.Fatal("next ClaimWait is still waiting")
		}
	})
}
