package nextrun

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"testing"
	"time"

	"github.com/DragonUncaged/exyron-go/internal/millis"
)

func readVectors(t *testing.T, name string, into any) {
	t.Helper()
	data, err := os.ReadFile("../../spec/vectors/" + name) //nolint:gosec // The names are in this file.
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(data, into); err != nil {
		t.Fatal(err)
	}
}

func noRandom() float64 { panic("random was called for a delay without jitter") }

func TestBackoffVectors(t *testing.T) {
	var cases []struct {
		Backoff                 string
		Attempt                 int
		BackoffBase, BackoffCap *float64
		Delay                   float64
	}
	readVectors(t, "backoff.json", &cases)
	if len(cases) == 0 {
		t.Fatal("backoff.json has no cases")
	}
	duration := func(ms *float64) *time.Duration {
		if ms == nil {
			return nil
		}
		return new(millis.Duration(*ms))
	}
	for _, c := range cases {
		run := Run{
			Attempt: c.Attempt, MaxAttempts: c.Attempt + 1, Backoff: c.Backoff, BackoffJitter: new(false),
			BackoffBase: duration(c.BackoffBase), BackoffCap: duration(c.BackoffCap),
		}
		got := Decide(run, errors.New("boom"), noRandom)
		if want := millis.Duration(c.Delay); got.Outcome != Retry || got.Delay != want {
			t.Errorf("%+v: got %+v, want a delay of %v", c, got, want)
		}
	}
}

// Two groups of cases are left out. In the first the Node version decides by the words
// in a message without a category, which this version does not do. The second is a dead
// job that is purged, which does not happen after a run.
func TestFailureVectors(t *testing.T) {
	var cases []struct {
		Name                string
		Attempt, MaxRetries int
		Event               struct {
			Kind, Category, Reason string
			Message                string
			Delay                  float64
		}
		Decision struct {
			Outcome string
			Delay   float64
			Reason  *string
		}
	}
	readVectors(t, "failures.json", &cases)
	leftOut := map[string]bool{
		`no category, message "Invalid address"`:   true,
		`no category, message "Validation failed"`: true,
		"a dead job is purged":                     true,
	}
	ran := 0
	for _, c := range cases {
		if leftOut[c.Name] {
			delete(leftOut, c.Name)
			continue
		}
		ran++
		t.Run(c.Name, func(t *testing.T) {
			var err error
			switch c.Event.Kind {
			case "throw":
				err = errors.New(c.Event.Message)
				if c.Event.Category == "validation" || c.Event.Category == "fatal" {
					err = &PermanentError{Err: err}
				}
			case "no handler":
				err = &PermanentError{Err: errors.New(*c.Decision.Reason)} // Its text is the worker's.
			case "dead letter":
				err = &PermanentError{Err: errors.New(c.Event.Reason)}
			case "requeue":
				err = &RetryError{After: millis.Duration(c.Event.Delay)}
			default:
				t.Fatalf("the event %q is not known", c.Event.Kind)
			}
			run := Run{
				Attempt: c.Attempt, MaxAttempts: c.MaxRetries,
				Backoff: "fixed", BackoffBase: new(5 * time.Second), BackoffJitter: new(false),
			}
			got := Decide(run, err, noRandom)
			if want := map[string]Outcome{"retry": Retry, "dead": DeadLetter}[c.Decision.Outcome]; got.Outcome != want {
				t.Errorf("the outcome is %d, want %s", got.Outcome, c.Decision.Outcome)
			}
			if want := millis.Duration(c.Decision.Delay); got.Delay != want {
				t.Errorf("the delay is %v, want %v", got.Delay, want)
			}
			if want := c.Decision.Reason; (got.Reason == nil) != (want == nil) || want != nil && got.Reason.Error() != *want {
				t.Errorf("the reason is %v, want %v", got.Reason, want)
			}
		})
	}
	if ran == 0 || len(leftOut) > 0 {
		t.Errorf("%d cases ran, and these to leave out were not found: %v", ran, leftOut)
	}
}

func TestDecide(t *testing.T) {
	boom := errors.New("boom")
	last := Run{Attempt: 3, MaxAttempts: 3}
	first := Run{Attempt: 1, MaxAttempts: 3, Backoff: "fixed", BackoffJitter: new(false)}
	blank := errors.New("")
	both := errors.Join(&RetryError{After: time.Second, Err: boom}, &PermanentError{Err: boom})
	wrap := func(err error) error { return fmt.Errorf("while sending: %w", err) }

	for name, c := range map[string]struct {
		run  Run
		err  error
		want Decision
	}{
		"no error":                            {last, nil, Decision{Outcome: Complete}},
		"an error with runs left":             {first, boom, Decision{Retry, time.Second, boom}},
		"an error on the last run":            {last, boom, Decision{DeadLetter, 0, boom}},
		"an error without a text":             {first, blank, Decision{Retry, time.Second, errors.New("Error")}},
		"the last error, without a text":      {last, blank, Decision{DeadLetter, 0, errors.New("Error")}},
		"several errors without a text":       {first, errors.Join(blank, blank), Decision{Retry, time.Second, errors.New("Error")}},
		"permanent, without a text":           {first, &PermanentError{blank}, Decision{DeadLetter, 0, errors.New("Error")}},
		"retry after, without a text":         {last, &RetryError{time.Minute, blank}, Decision{Retry, time.Minute, errors.New("Error")}},
		"permanent, with runs left":           {first, &PermanentError{boom}, Decision{DeadLetter, 0, &PermanentError{boom}}},
		"permanent inside another error":      {first, wrap(&PermanentError{boom}), Decision{DeadLetter, 0, wrap(&PermanentError{boom})}},
		"permanent and retry after":           {first, both, Decision{DeadLetter, 0, both}},
		"retry after, on the last run":        {last, &RetryError{time.Minute, boom}, Decision{Retry, time.Minute, &RetryError{time.Minute, boom}}},
		"retry after, inside another error":   {last, wrap(&RetryError{time.Minute, boom}), Decision{Retry, time.Minute, wrap(&RetryError{time.Minute, boom})}},
		"retry after, with nothing to store":  {last, &RetryError{After: time.Minute}, Decision{Retry, time.Minute, nil}},
		"retry after less than a millisecond": {last, &RetryError{After: 1}, Decision{Retry, time.Millisecond, nil}},
		"retry after a fraction":              {last, &RetryError{After: 1500 * time.Microsecond}, Decision{Retry, 2 * time.Millisecond, nil}},
		"retry after a time in the past":      {last, &RetryError{After: -time.Second}, Decision{Retry, 0, nil}},
		"an error that says it is invalid":    {first, errors.New("invalid, fatal"), Decision{Retry, time.Second, errors.New("invalid, fatal")}},
	} {
		got := Decide(c.run, c.err, noRandom)
		if got.Outcome != c.want.Outcome || got.Delay != c.want.Delay || fmt.Sprint(got.Reason) != fmt.Sprint(c.want.Reason) {
			t.Errorf("%s: got %+v, want %+v", name, got, c.want)
		}
	}
}

// The delays were computed by the Node version with Math.random replaced by a function
// that returns the number here.
func TestJitter(t *testing.T) {
	for _, c := range []struct {
		run    Run
		random float64
		want   float64
	}{
		{Run{Attempt: 1}, 0, 750},
		{Run{Attempt: 1}, 0.5, 1000},
		{Run{Attempt: 1}, 0.999999, 1250},
		{Run{Attempt: 1, BackoffJitter: new(true)}, 0.25, 875},
		{Run{Attempt: 20}, 0.75, 337_500}, // past the cap
		{Run{Attempt: 2, Backoff: "linear"}, 0.123456789, 1623},
		{Run{Attempt: 1, Backoff: "fixed", BackoffBase: new(2 * time.Millisecond)}, 0, 2}, // 1.5 goes up
		{Run{Attempt: 1, Backoff: "fixed", BackoffBase: new(time.Duration(0))}, 0.9, 0},
	} {
		c.run.MaxAttempts = 100
		got := Decide(c.run, errors.New("boom"), func() float64 { return c.random })
		if want := millis.Duration(c.want); got.Delay != want {
			t.Errorf("%+v with %v waits %v, want %v", c.run, c.random, got.Delay, want)
		}
	}
}

func TestDelayAtTheEdges(t *testing.T) {
	const longest = time.Duration(math.MaxInt64)
	for name, c := range map[string]struct {
		run  Run
		want time.Duration
	}{
		"run zero waits half the base":   {Run{Attempt: 0}, 500 * time.Millisecond},
		"an unknown kind is exponential": {Run{Attempt: 3, Backoff: "custom"}, 4 * time.Second},
		"a negative base":                {Run{Attempt: 3, BackoffBase: new(-time.Second)}, 0},
		"a negative cap":                 {Run{Attempt: 3, BackoffCap: new(-time.Second)}, 0},
		"a base of zero, many runs":      {Run{Attempt: 5000, BackoffBase: new(time.Duration(0))}, 0},
		"as long as can be":              {Run{Attempt: 5000, BackoffCap: new(longest)}, longest},
	} {
		c.run.MaxAttempts, c.run.BackoffJitter = math.MaxInt, new(false)
		if got := Decide(c.run, errors.New("boom"), noRandom); got.Delay != c.want {
			t.Errorf("%s: the delay is %v, want %v", name, got.Delay, c.want)
		}
	}
}
