package exyron_test

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"strings"
	"testing"
	"time"

	exyron "github.com/DragonUncaged/exyron-go"
	"github.com/DragonUncaged/exyron-go/memstore"
)

type resize struct {
	URL   string `json:"url"`
	Width int    `json:"width"`
}

type resized struct {
	Bytes int64 `json:"bytes"`
}

// send is a handler without a result.
func send(context.Context, string) error { return nil }

var errWidth = errors.New("the width must be positive")

// checked refuses itself on a value, and checkedPointer on a pointer.
type checked struct{ Width int }

func (c checked) Validate() error {
	if c.Width <= 0 {
		return errWidth
	}
	return nil
}

type checkedPointer struct{ Width int }

func (c *checkedPointer) Validate() error { return checked{c.Width}.Validate() }

// upper has its JSON methods on the pointer.
type upper struct{ text string }

func (u *upper) MarshalJSON() ([]byte, error) { return json.Marshal(strings.ToUpper(u.text)) }

func (u *upper) UnmarshalJSON(data []byte) error { return json.Unmarshal(data, &u.text) }

type nullInt int

func (nullInt) MarshalJSON() ([]byte, error) { return []byte(" null "), nil }

func newWorker(t *testing.T, store exyron.Storage, config exyron.WorkerConfig) *exyron.Worker {
	t.Helper()
	config.Queues = map[string]int{"work": 1}
	worker, err := exyron.NewWorker(store, config)
	if err != nil {
		t.Fatal(err)
	}
	return worker
}

func TestTaskNames(t *testing.T) {
	for name, want := range map[string]error{
		"": exyron.ErrInvalidJob, "\xff": exyron.ErrInvalidJob, "job": exyron.ErrInvalidQueue, "lock": exyron.ErrInvalidQueue,
	} {
		task := exyron.NewTask[string, exyron.None](name)
		if _, err := task.NewJob("in"); !errors.Is(err, want) {
			t.Errorf("NewJob for %q returned %v", name, err)
		}
		if err := exyron.Handle(newWorker(t, memstore.New(), exyron.WorkerConfig{}), task, exyron.NoResult(send)); !errors.Is(err, want) {
			t.Errorf("Handle for %q returned %v", name, err)
		}
	}
	var none exyron.Task[string, string]
	if _, err := none.NewJob("in"); !errors.Is(err, exyron.ErrInvalidJob) {
		t.Errorf("NewJob for the zero task returned %v", err)
	}

	task := exyron.NewTask[string, exyron.None]("job", exyron.Queue("jobs"))
	if job := newJob(t, task); job.Name != "job" || job.Queue != "jobs" || task.Name() != "job" || task.Queue() != "jobs" {
		t.Errorf("the job is %+v", job)
	}
	if task := exyron.NewTask[string, exyron.None]("mail"); task.Queue() != "mail" {
		t.Errorf("the queue is %q", task.Queue())
	}
}

// payloadOf returns the payload that an input gets.
func payloadOf[In any](t *testing.T, in In) string {
	t.Helper()
	job, err := exyron.NewTask[In, exyron.None]("mail").NewJob(in)
	if err != nil {
		t.Fatal(err)
	}
	return string(job.Payload)
}

func TestPayloads(t *testing.T) {
	type object struct {
		Text  string            `json:"text"`
		List  []string          `json:"list"`
		Map   map[string]int    `json:"map"`
		Big   int64             `json:"big"`
		Safe  int64             `json:"safe,string"`
		At    time.Time         `json:"at"`
		For   time.Duration     `json:"for"`
		Extra map[string]string `json:"extra,omitempty"`
	}
	for _, c := range []struct{ name, got, want string }{
		{"no input", payloadOf(t, exyron.None{}), `null`},
		{"nil", payloadOf[any](t, nil), `null`},
		{"empty text", payloadOf(t, ""), `""`},
		{"an empty list", payloadOf(t, []int{}), `[]`},
		{"a nil list", payloadOf(t, []int(nil)), `null`},
		{"null accepted by a JSON unmarshaler", payloadOf(t, json.RawMessage(`null`)), `null`},
		{"signs", payloadOf(t, "a<b>&c 日本 😀"), `"a<b>&c 日本 😀"`},
		{"line separators", payloadOf(t, "\u2028"), `"\u2028"`},
		{"the largest whole number", payloadOf(t, uint64(math.MaxUint64)), `18446744073709551615`},
		{"JSON", payloadOf(t, json.RawMessage(` { "a" : 1 } `)), `{"a":1}`},
		{"a method on the pointer", payloadOf(t, upper{"a"}), `"A"`},
		{"bytes", payloadOf(t, []byte("\xff")), `"/w=="`},
		{
			"an object", payloadOf(t, object{List: []string{}, Big: 1<<53 + 1, Safe: 1<<53 + 1, At: time.Unix(0, 5).UTC(), For: time.Second}),
			`{"text":"","list":[],"map":null,"big":9007199254740993,"safe":"9007199254740993","at":"1970-01-01T00:00:00.000000005Z","for":1000000000}`,
		},
	} {
		if c.got != c.want {
			t.Errorf("%s: the payload is %s, not %s", c.name, c.got, c.want)
		}
	}
}

func TestNewJobRejectsMarshaledNull(t *testing.T) {
	task := exyron.NewTask[nullInt, exyron.None]("mail")
	job, err := task.NewJob(1)
	if job != nil || !errors.Is(err, exyron.ErrInvalidJob) || !strings.Contains(err.Error(), "the payload does not fit exyron_test.nullInt: it is null") {
		t.Fatalf("NewJob returned %v, %v", job, err)
	}
}

func refuses[In any](t *testing.T, name string, in In, cause error) {
	t.Helper()
	store := &adds{Storage: memstore.New()}
	job, err := exyron.NewTask[In, exyron.None]("mail").Enqueue(t.Context(), newClient(t, store), in)
	if job != nil || !errors.Is(err, exyron.ErrInvalidJob) || (cause != nil && !errors.Is(err, cause)) || !strings.Contains(err.Error(), "mail") {
		t.Errorf("%s: Enqueue returned %v, %v", name, job, err)
	}
	if len(store.calls) > 0 {
		t.Errorf("%s: the store was called", name)
	}
}

func TestRefusedInputs(t *testing.T) {
	refuses(t, "Validate on the value", checked{}, errWidth)
	refuses(t, "Validate on the pointer", checkedPointer{}, errWidth)
	refuses(t, "a pointer with Validate", &checkedPointer{}, errWidth)
	refuses(t, "an interface with Validate", any(checked{}), errWidth)
	refuses(t, "a nil pointer with Validate", (*checkedPointer)(nil), nil)
	refuses(t, "a function", func() {}, nil)
	refuses(t, "NaN", math.NaN(), nil)
	refuses(t, "broken JSON", json.RawMessage("{"), nil)
	refuses(t, "JSON not in UTF-8", json.RawMessage("\"\xff\""), nil)

	payloadOf(t, checked{Width: 1})
	payloadOf(t, checkedPointer{Width: 1})
	payloadOf(t, &checkedPointer{Width: 1})
	payloadOf(t, any(checked{Width: 1}))
}

// run gives a payload to a typed handler in a worker, and returns the job after its first run.
func run[In, Out any](t *testing.T, payload string, f func(context.Context, In) (Out, error)) (after *exyron.Job) {
	t.Helper()
	with(t, waits, exyron.WorkerConfig{}, func(b *bench) {
		if err := exyron.Handle(b.worker, exyron.NewTask[In, Out]("work"), f); err != nil {
			t.Fatal(err)
		}
		id := b.add(func(j *exyron.Job) { j.Payload = json.RawMessage(payload) })[0]
		b.start()
		after = b.job(id)
		b.clean()
	})
	return after
}

func TestTypedHandler(t *testing.T) {
	got := run(t, `{"url":"a","width":3,"added later":{"x":1}}`, func(_ context.Context, in resize) (resized, error) {
		return resized{Bytes: int64(len(in.URL) + in.Width)}, nil
	})
	if got.Status != exyron.StatusCompleted || string(got.Result) != `{"bytes":4}` {
		t.Errorf("the job is %+v", got)
	}
}

func TestResults(t *testing.T) {
	none := run(t, `"in"`, exyron.NoResult(send))
	if none.Status != exyron.StatusCompleted || none.Result != nil {
		t.Errorf("without a result, the job is %+v", none)
	}
	null := run(t, `"in"`, func(context.Context, string) (*resized, error) { return nil, nil })
	if null.Status != exyron.StatusCompleted || string(null.Result) != "null" {
		t.Errorf("with a nil result, the job is %+v", null)
	}
	signs := run(t, `"in"`, func(context.Context, string) (string, error) { return "<&>", nil })
	if string(signs.Result) != `"<&>"` {
		t.Errorf("the result is %s", signs.Result)
	}
	bad := run(t, `"in"`, func(context.Context, string) (float64, error) { return math.NaN(), nil })
	if bad.Status != exyron.StatusPending || bad.Attempt != 2 || !strings.Contains(bad.Error.Message, "result") {
		t.Errorf("with a result that is no JSON, the job is %+v, %+v", bad, bad.Error)
	}
	failed := run(t, `"in"`, func(context.Context, string) (string, error) { return "lost", errDown })
	if failed.Status != exyron.StatusPending || failed.Result != nil || failed.Error.Message != errDown.Error() {
		t.Errorf("after an error, the job is %+v, %+v", failed, failed.Error)
	}
	permanent := run(t, `"in"`, func(context.Context, string) (string, error) { return "", exyron.Permanent(errDown) })
	if permanent.Status != exyron.StatusDead {
		t.Errorf("after Permanent, the job is %+v", permanent)
	}
}

func deadLetters[In any](t *testing.T, name, payload, reason string) {
	t.Helper()
	got := run(t, payload, func(context.Context, In) (exyron.None, error) {
		t.Errorf("%s: the function was called", name)
		return exyron.None{}, nil
	})
	if got.Status != exyron.StatusDead || got.Attempt != 1 || got.Error == nil || !strings.Contains(got.Error.Message, reason) {
		t.Errorf("%s: the job is %+v, %+v", name, got, got.Error)
	}
}

func TestPayloadsThatDoNotFit(t *testing.T) {
	deadLetters[resize](t, "text for an object", `"a"`, "does not fit exyron_test.resize")
	deadLetters[resize](t, "text for a number", `{"width":"3"}`, "width")
	deadLetters[resize](t, "a fraction for a whole number", `{"width":3.5}`, "3.5")
	deadLetters[resize](t, "null for an object", ` null `, "null")
	deadLetters[string](t, "null for a text", `null`, "null")
	deadLetters[int8](t, "a number too large", `300`, "300")
	deadLetters[checked](t, "refused by Validate", `{"Width":-1}`, errWidth.Error())
	deadLetters[checkedPointer](t, "refused by Validate on the pointer", `{"Width":-1}`, errWidth.Error())
	deadLetters[*checkedPointer](t, "null for a pointer with Validate", `null`, "nil")
}

func fits[In any](t *testing.T, name, payload string) {
	t.Helper()
	if got := run(t, payload, exyron.NoResult(func(context.Context, In) error { return nil })); got.Status != exyron.StatusCompleted {
		t.Errorf("%s: the job is %+v, %+v", name, got, got.Error)
	}
}

func TestPayloadsThatFit(t *testing.T) {
	fits[exyron.None](t, "null for no input", `null`)
	fits[struct{}](t, "null for a struct without fields", `null`)
	fits[*resize](t, "null for a pointer", `null`)
	fits[any](t, "null for anything", `null`)
	fits[map[string]int](t, "null for a map", `null`)
	fits[json.RawMessage](t, "null for JSON", `null`)
	fits[upper](t, "null for a type that reads it", `null`)
	fits[checked](t, "a valid input", `{"Width":1}`)
}

// The ID is the same in each run, so that work can be repeated.
func TestJobFromContext(t *testing.T) {
	with(t, waits, exyron.WorkerConfig{}, func(b *bench) {
		var seen []string
		err := exyron.Handle(b.worker, exyron.NewTask[any, exyron.None]("work"), exyron.NoResult(func(ctx context.Context, _ any) error {
			job, ok := exyron.JobFromContext(ctx)
			if !ok || job.Attempt != len(seen)+1 {
				t.Errorf("the job is %+v, %v", job, ok)
				return nil
			}
			if seen = append(seen, job.ID); len(seen) < 3 {
				return errDown
			}
			return nil
		}))
		if err != nil {
			t.Fatal(err)
		}
		id := b.add(nil)[0]
		b.start()
		b.pass(time.Minute)
		b.is(id, exyron.StatusCompleted, 3)
		if len(seen) != 3 || seen[0] != id || seen[1] != id || seen[2] != id {
			t.Errorf("the ids are %v, not %s", seen, id)
		}
		b.clean()
	})

	if job, ok := exyron.JobFromContext(context.Background()); ok || job != nil {
		t.Errorf("without a job, it is %v, %v", job, ok)
	}
	want := exyron.NewJob("mail", nil)
	if job, ok := exyron.JobFromContext(exyron.ContextWithJob(context.Background(), want)); !ok || job != want {
		t.Errorf("the job is %v, %v", job, ok)
	}
}

func TestHandleErrors(t *testing.T) {
	task := exyron.NewTask[string, exyron.None]("work")
	worker := newWorker(t, memstore.New(), exyron.WorkerConfig{})
	if err := exyron.Handle(worker, task, nil); err == nil {
		t.Error("a nil function was taken")
	}
	if err := exyron.Handle(worker, task, exyron.NoResult[string](nil)); err == nil {
		t.Error("NoResult hides a nil function")
	}
	if err := exyron.Handle(worker, task, exyron.NoResult(send)); err != nil {
		t.Error(err)
	}
	if err := exyron.Handle(worker, task, exyron.NoResult(send)); err == nil {
		t.Error("a second function was taken")
	}
}
