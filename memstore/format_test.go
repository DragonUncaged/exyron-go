package memstore_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"math/rand/v2"
	"os"
	"reflect"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	exyron "github.com/DragonUncaged/exyron-go"
	"github.com/DragonUncaged/exyron-go/internal/format"
	"github.com/DragonUncaged/exyron-go/memstore"
)

// The cases of jobs.json were made by the Node version. The store has to take each job through
// the same steps to the same state.
func TestVectors(t *testing.T) {
	data, err := os.ReadFile("../spec/vectors/jobs.json")
	if err != nil {
		t.Fatal(err)
	}
	var cases []struct {
		Name string
		Job  struct {
			Attempt                int
			StartedAt, CompletedAt time.Time
		}
		Steps []struct {
			Do, Result   string
			Reason       *string
			Delay        int
			CountAttempt bool
		}
		Stored struct{ Redis map[string]string }
	}
	if err := json.Unmarshal(data, &cases); err != nil {
		t.Fatal(err)
	}
	if len(cases) == 0 {
		t.Fatal("jobs.json has no cases")
	}
	// Both change a job while it runs, which no store can do yet. What that leaves behind is read
	// in internal/format.
	leftOut := map[string]bool{
		"result, error with a code, and meta changed while it runs": true,
		"result set to null while it runs":                          true,
	}
	for _, c := range cases {
		if leftOut[c.Name] {
			delete(leftOut, c.Name)
			continue
		}
		t.Run(c.Name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s := newTester(t)
				want := format.Decode(c.Stored.Redis)
				var claims []exyron.Claim
				for _, step := range c.Steps {
					switch step.Do {
					case "enqueue", "schedule":
						// The RunAt of the first kind was over when the vectors were made, so it has
						// to be over here. The second kind has to wait.
						time.Sleep(time.Until(time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)))
						job := asAdded(c.Stored.Redis)
						job.Attempt, job.StartedAt, job.CompletedAt = c.Job.Attempt, c.Job.StartedAt, c.Job.CompletedAt
						s.ok(s.Enqueue(t.Context(), job))
					case "promote":
						time.Sleep(time.Until(want.RunAt))
						s.promotes(1, 1, time.Time{})
					case "claim":
						got, err := s.Claim(t.Context(), want.Queue, 1)
						s.ok(err)
						claims = got
					case "complete":
						s.ok(s.Complete(t.Context(), claims[0], json.RawMessage(step.Result)))
					case "retry", "dead", "fail":
						failure := exyron.Failure{Delay: time.Duration(step.Delay) * time.Millisecond}
						failure.Status = map[string]exyron.Status{
							"retry": exyron.StatusPending, "dead": exyron.StatusDead, "fail": exyron.StatusFailed,
						}[step.Do]
						if step.Reason != nil {
							failure.Err = errors.New(*step.Reason)
						}
						s.ok(s.Fail(t.Context(), claims[0], failure))
						if step.Delay > 0 {
							want.RunAt = time.Now().UTC().Add(failure.Delay)
						}
					case "return":
						_, err := s.Release(t.Context(), claims, step.CountAttempt)
						s.ok(err)
					default:
						t.Fatalf("the step %q is not known", step.Do)
					}
				}
				got, err := s.Job(t.Context(), want.ID)
				s.ok(err)
				// The vectors hold agreed times in place of those of the clock.
				if len(claims) > 0 && !want.StartedAt.IsZero() && !got.StartedAt.IsZero() {
					want.StartedAt = got.StartedAt
				}
				if len(claims) > 0 && !want.CompletedAt.IsZero() && !got.CompletedAt.IsZero() {
					want.CompletedAt = got.CompletedAt
				}
				if !reflect.DeepEqual(got, want) {
					t.Errorf("the job is\n%+v\nwant\n%+v", got, want)
				}
			})
		})
	}
	if len(leftOut) > 0 {
		t.Errorf("these cases to leave out were not found: %v", leftOut)
	}
}

// asAdded returns the job that became the hash, from the fields that no step changes.
func asAdded(hash map[string]string) *exyron.Job {
	added := map[string]string{}
	for _, name := range []string{"id", "queue", "name", "payload", "priority", "max_retries", "created_at", "_ext"} {
		added[name] = hash[name]
	}
	return format.Decode(added)
}

// A job reads back as it does from Redis, whatever is in it.
func TestJobsReadBackAsFromRedis(t *testing.T) {
	random := rand.New(rand.NewPCG(1, 2)) //nolint:gosec // The jobs have to repeat.
	texts := []string{"", "a", "ü \x00 <b> \"\\"}
	raws := []string{"null", " null ", "{}", ` {"a": [1, "ü"]} `, "0", `""`}
	durations := []time.Duration{0, 1, -1, time.Millisecond, 1500 * time.Microsecond, -1500 * time.Microsecond, time.Hour, 1<<63 - 1, -1 << 63}
	times := []time.Time{{}, time.Unix(1, 1999999), time.Unix(-1, 1), time.Date(-3, 1, 1, 0, 0, 0, 1, time.UTC), time.Date(2026, 1, 2, 3, 4, 5, 6789012, time.FixedZone("", 3600))}

	store := memstore.New()
	for range 5000 {
		job := exyron.NewJob("work", json.RawMessage(pick(random, raws)))
		v := reflect.ValueOf(job).Elem()
		for i := range v.NumField() {
			name, field := v.Type().Field(i).Name, v.Field(i)
			if random.IntN(2) == 0 {
				continue
			}
			switch value := field.Addr().Interface().(type) {
			case **string:
				*value = new(pick(random, texts))
			case *time.Duration:
				*value = pick(random, durations)
			case **time.Duration:
				*value = new(pick(random, durations))
			case **bool:
				*value = new(random.IntN(2) == 0)
			case **float64:
				*value = new(float64(random.IntN(9)) / 4)
			case *float64:
				*value = float64(random.IntN(9) - 4)
			case *int:
				*value = random.IntN(4)
			case *exyron.Backoff:
				*value = pick(random, []exyron.Backoff{"", "fixed", "linear", "exponential", "custom"})
			case **exyron.JobError:
				*value = &exyron.JobError{Message: pick(random, texts), Code: new(pick(random, texts)), Retryable: true}
			case *time.Time:
				if name != "CreatedAt" {
					*value = pick(random, times)
				}
			case *json.RawMessage:
				switch name {
				case "Result":
					*value = json.RawMessage(pick(random, raws))
				case "Meta":
					*value = json.RawMessage(pick(random, []string{"{}", ` {"a": 1} `}))
				}
			case *string, *exyron.Status:
			default:
				t.Fatalf("the test does not know the type of %s", name)
			}
		}
		if err := store.Enqueue(t.Context(), job); err != nil {
			t.Fatal(err)
		}
		got, err := store.Job(t.Context(), job.ID)
		if err != nil {
			t.Fatal(err)
		}
		stored, err := format.Encode(job)
		if err != nil {
			t.Fatal(err)
		}
		hash := map[string]string{}
		for pair := range slices.Chunk(stored, 2) {
			hash[pair[0]] = pair[1]
		}
		want := format.Decode(hash)
		for _, job := range []*exyron.Job{got, want} { // Packed JSON loses its spaces on Redis.
			for _, raw := range []*json.RawMessage{&job.Result, &job.Meta} {
				if *raw != nil {
					var text bytes.Buffer
					if err := json.Compact(&text, *raw); err != nil {
						t.Fatal(err)
					}
					*raw = text.Bytes()
				}
			}
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("the job\n%+v\nreads back as\n%+v\nand from Redis as\n%+v", job, got, want)
		}
	}
}

func pick[T any](random *rand.Rand, list []T) T { return list[random.IntN(len(list))] }
