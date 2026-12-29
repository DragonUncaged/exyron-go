package exyron_test

import (
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	exyron "github.com/DragonUncaged/exyron-go"
)

func TestErrorsKeepTheirCause(t *testing.T) {
	for name, err := range map[string]error{
		"Permanent":  exyron.Permanent(io.EOF),
		"RetryAfter": exyron.RetryAfter(time.Second, io.EOF),
		"PanicError": &exyron.PanicError{Value: io.EOF},
	} {
		if !errors.Is(err, io.EOF) {
			t.Errorf("%s hides the error it was given", name)
		}
	}
	// The text is stored with the job, so it is the one of the cause.
	if text := exyron.Permanent(io.EOF).Error(); text != "EOF" {
		t.Errorf("the text of Permanent is %q", text)
	}
	if text := exyron.RetryAfter(time.Second, io.EOF).Error(); text != "EOF" {
		t.Errorf("the text of RetryAfter is %q", text)
	}
}

func TestErrorsWithoutACause(t *testing.T) {
	if err := exyron.Permanent(nil); err != nil {
		t.Errorf("Permanent(nil) is %v", err)
	}
	err := exyron.RetryAfter(time.Minute, nil)
	if err == nil || err.Error() != "retry after 1m0s" || errors.Unwrap(err) != nil {
		t.Errorf("RetryAfter with nil is %v", err)
	}
	panicked := &exyron.PanicError{Value: 7, Stack: []byte("goroutine 1")}
	if panicked.Error() != "panic: 7" || errors.Unwrap(panicked) != nil {
		t.Errorf("a panic with a number is %v", panicked)
	}
}

// FailureAfter gives a program without a Worker the rules of one.
func TestFailureAfter(t *testing.T) {
	job := exyron.NewJob("mail", nil)
	job.MaxAttempts = 3
	job.Backoff = exyron.BackoffLinear
	job.BackoffBase = new(2 * time.Second)
	job.BackoffJitter = new(false)
	boom := errors.New("boom")
	for name, c := range map[string]struct {
		attempt int
		err     error
		status  exyron.Status
		delay   time.Duration
		text    string
	}{
		"the first run failed":      {1, boom, exyron.StatusPending, 2 * time.Second, "boom"},
		"the second run failed":     {2, boom, exyron.StatusPending, 4 * time.Second, "boom"},
		"the last run failed":       {3, boom, exyron.StatusDead, 0, "boom"},
		"another run cannot help":   {1, exyron.Permanent(boom), exyron.StatusDead, 0, "boom"},
		"a wrapped permanent error": {1, fmt.Errorf("send: %w", exyron.Permanent(boom)), exyron.StatusDead, 0, "send: boom"},
		"run again at a given time": {3, exyron.RetryAfter(time.Minute, boom), exyron.StatusPending, time.Minute, "boom"},
		"an error without a text":   {3, errors.New(" "), exyron.StatusDead, 0, "Error"},
	} {
		job.Attempt = c.attempt
		got := exyron.FailureAfter(job, c.err)
		if got.Status != c.status || got.Delay != c.delay || got.Err == nil || got.Err.Error() != c.text {
			t.Errorf("%s: the failure is %+v, want %s after %v with the text %q", name, got, c.status, c.delay, c.text)
		}
	}

	// Without an error to store, the job keeps the one it had.
	job.Attempt = 3
	if got := exyron.FailureAfter(job, exyron.RetryAfter(time.Second, nil)); got.Status != exyron.StatusPending || got.Delay != time.Second || got.Err != nil {
		t.Errorf("after RetryAfter without an error the failure is %+v", got)
	}
	// A run that did not fail has no failure.
	if got := exyron.FailureAfter(job, nil); got != (exyron.Failure{}) {
		t.Errorf("without an error the failure is %+v", got)
	}
	// The job is only read.
	if job.Attempt != 3 || *job.BackoffBase != 2*time.Second || *job.BackoffJitter {
		t.Errorf("the job was changed: %+v", job)
	}
}

func ExamplePermanent() {
	handler := func(address string) error {
		if address == "" {
			return exyron.Permanent(errors.New("no address")) // Another run cannot help.
		}
		return nil
	}
	fmt.Println(handler(""))
	// Output: no address
}

func ExampleRetryAfter() {
	handler := func() error {
		return exyron.RetryAfter(30*time.Second, errors.New("the server asked us to wait"))
	}
	fmt.Println(handler())
	// Output: the server asked us to wait
}

// The text of a panic is needed to store and to log it, so it must not panic itself.
func TestPanicErrorWithAValueThatPanics(t *testing.T) {
	if text := (&exyron.PanicError{Value: panicsInError{}}).Error(); !strings.Contains(text, "panicsInError") {
		t.Errorf("the text is %q", text)
	}
}
