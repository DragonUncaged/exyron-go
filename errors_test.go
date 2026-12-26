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
