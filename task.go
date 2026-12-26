package exyron

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"unicode/utf8"
)

// Task binds the name of a job to the types of its input and its result, and to the options that
// its jobs have unless they say otherwise. Make one with [NewTask], in a package that both
// programs import: the one that adds the jobs and the one that runs them.
//
// A Task never changes and may be used by many goroutines at once.
//
// # What is stored
//
// The input is stored as JSON, as encoding/json writes it, so field names and other details come
// from the json tags of In. A program in another language reads and writes the same JSON. Three
// things to know when the other one is Node:
//
//   - JavaScript rounds whole numbers beyond 2^53 - 1. Give such a field the tag
//     `json:",string"`.
//   - A [time.Duration] is written as a number of nanoseconds.
//   - Text that is not UTF-8 is stored with U+FFFD in place of what is wrong. Use a []byte for
//     such data, which is written as base64.
//
// # Checking the input
//
// If In, or a pointer to it, has a method
//
//	Validate() error
//
// it is called before a job is made, and again before the handler gets the input. With an
// interface type such as any for In, the value itself must have the method.
//
// The worker ignores fields of the JSON that In does not have. So a new field can be added first to
// the program that adds jobs, and later to the one that runs them.
type Task[In, Out any] struct {
	name     string
	settings settings // err holds everything that is wrong with the task
}

// None is the input of a [Task] that needs none, or the result of one that has none. As an input
// it is stored as null, and as a result nothing is stored. [NoResult] makes a handler for a task
// whose result is None.
type None struct{}

// MarshalJSON implements [json.Marshaler].
func (None) MarshalJSON() ([]byte, error) { return []byte("null"), nil }

// NewTask returns a task for the jobs with this name. The options are those of each of its jobs,
// unless the job says otherwise.
//
// It does nothing else, and it does not fail. If the name or an option cannot be used, every use of
// the task returns an error that says so: [Handle], [Task.NewJob] and [Task.Enqueue].
//
// If the name is known only at run time, or the input has no type of its own, make a task where
// you need it. This costs next to nothing:
//
//	job, err := exyron.NewTask[any, any](name).Enqueue(ctx, client, map[string]any{"to": "Ada"})
func NewTask[In, Out any](name string, options ...Option) Task[In, Out] {
	s := defaultSettings()
	if !utf8.ValidString(name) {
		s.refuse("the name is not UTF-8")
	}
	s.apply(options)
	if s.queue == "" {
		if err := CheckQueue(name); err != nil {
			s.fail(fmt.Errorf("%w; use the option Queue", err))
		}
	}
	return Task[In, Out]{name: name, settings: s}
}

// Name returns the name of the jobs.
func (t Task[In, Out]) Name() string { return t.name }

// Queue returns the queue in which the jobs wait, unless a job says otherwise. Use it for the
// Queues of a [WorkerConfig].
func (t Task[In, Out]) Queue() string {
	if t.settings.queue != "" {
		return t.settings.queue
	}
	return t.name
}

// err returns what is wrong with the task.
func (t Task[In, Out]) err() error {
	if t.name == "" {
		return fmt.Errorf("%w: a task needs a name", ErrInvalidJob)
	}
	if t.settings.err != nil {
		return fmt.Errorf("task %q: %w", t.name, t.settings.err)
	}
	return nil
}

// NewJob returns a job that is ready for [Client.Enqueue]. Nothing is stored yet. Use it to add
// several jobs in one call, or to change a field for which there is no option, such as Meta.
//
// It returns an error if the task or an option cannot be used, if the Validate method of the input
// refuses it, if the input cannot be written as JSON, or if it is written as null for a type
// that cannot take null. All of these errors match [ErrInvalidJob] or [ErrInvalidQueue], and
// the one from Validate can be found with [errors.As] too.
func (t Task[In, Out]) NewJob(in In, options ...Option) (*Job, error) {
	if err := t.err(); err != nil {
		return nil, err
	}
	s := t.settings
	s.apply(options)
	if s.err != nil {
		return nil, fmt.Errorf("task %q: %w", t.name, s.err)
	}
	if err := validate(&in); err != nil {
		return nil, fmt.Errorf("task %q: %w: the input is not valid: %w", t.name, ErrInvalidJob, err)
	}
	payload, err := encodeJSON(&in)
	if err != nil {
		return nil, fmt.Errorf("task %q: %w: the input cannot be written as JSON: %w", t.name, ErrInvalidJob, err)
	}
	if string(payload) == "null" {
		inputType := reflect.TypeFor[In]()
		if !takesNull(inputType) {
			return nil, fmt.Errorf("task %q: %w", t.name, nullInputError(inputType))
		}
	}
	job := s.job(t.name, payload)
	if err := job.Validate(); err != nil {
		return nil, fmt.Errorf("task %q: %w", t.name, err)
	}
	return job, nil
}

// Enqueue makes a job and adds it with [Client.Enqueue].
//
// If it returns an error without a job, there is nothing to add: the error is one of
// [Task.NewJob]. If it returns an error and a job, the store may have taken the job or not. To add
// it again, pass that job to Client.Enqueue, which says what the errors mean. Calling this method
// again makes another job, and then both can run.
func (t Task[In, Out]) Enqueue(ctx context.Context, client *Client, in In, options ...Option) (*Job, error) {
	job, err := t.NewJob(in, options...)
	if err != nil {
		return nil, err
	}
	return job, client.Enqueue(ctx, job)
}

// Handle sets the function that runs the jobs of a task. It is an ordinary function: a test can
// call it without a queue. All that [Handler] says holds for it too: when ctx ends, what its errors
// do, and that a job can run more than once. [JobFromContext] gives it the job, whose ID is the
// same in each run.
//
// The result is stored as JSON. One that cannot be written as JSON counts as an error of the run. For
// a task without a result, see [NoResult].
//
// A job whose payload does not fit In goes to the dead letters at once, without calling the
// function, since another run cannot help. The same happens if the Validate method of the input
// refuses it. The job's error says why, and matches [ErrInvalidJob] in a [Middleware] and in the
// [JobDead] event. A payload of null fits only a type that has a nil, a struct without
// fields such as None, and one with an UnmarshalJSON method.
//
// Handle returns an error if something is wrong with the task, and in the cases of
// [Worker.Handle].
func Handle[In, Out any](worker *Worker, task Task[In, Out], f func(ctx context.Context, in In) (Out, error)) error {
	if err := task.err(); err != nil {
		return err
	}
	if f == nil {
		return fmt.Errorf("the handler for %q is nil", task.name)
	}
	null := takesNull(reflect.TypeFor[In]())
	_, silent := any(*new(Out)).(None)
	return worker.Handle(task.name, func(ctx context.Context, job *Job) (json.RawMessage, error) {
		var in In
		if err := decodeInput(job.Payload, &in, null); err != nil {
			return nil, Permanent(err)
		}
		out, err := f(ContextWithJob(ctx, job), in)
		if err != nil || silent {
			return nil, err
		}
		result, err := encodeJSON(&out)
		if err != nil {
			return nil, fmt.Errorf("the result cannot be written as JSON: %w", err)
		}
		return result, nil
	})
}

// NoResult turns a function without a result into one for [Handle]:
//
//	err := exyron.Handle(worker, SendMail, exyron.NoResult(sendMail))
func NoResult[In any](f func(ctx context.Context, in In) error) func(context.Context, In) (None, error) {
	if f == nil {
		return nil
	}
	return func(ctx context.Context, in In) (None, error) { return None{}, f(ctx, in) }
}

type jobKey struct{}

// JobFromContext returns the job that is being run, for a function that was given to [Handle].
// It reports false if there is none: in a test that calls the function directly, for example, or
// in a plain [Handler], which has the job already.
//
// The ID stays the same when a job runs again. So work under a key that is made from it can be
// repeated safely.
func JobFromContext(ctx context.Context) (*Job, bool) {
	job, ok := ctx.Value(jobKey{}).(*Job)
	return job, ok
}

// ContextWithJob returns a context from which [JobFromContext] gets the job. Handle does this
// itself. Use it to test a function that asks for its job.
func ContextWithJob(ctx context.Context, job *Job) context.Context {
	return context.WithValue(ctx, jobKey{}, job)
}

// encodeJSON writes *value without the HTML escapes of json.Marshal, as Node does. It takes a
// pointer so that MarshalJSON methods on pointers are found.
func encodeJSON[T any](value *T) (json.RawMessage, error) {
	var text bytes.Buffer
	encoder := json.NewEncoder(&text)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(value); err != nil {
		return nil, err
	}
	return bytes.TrimSuffix(text.Bytes(), []byte("\n")), nil
}

func decodeInput[In any](payload json.RawMessage, in *In, null bool) error {
	if !null && string(bytes.TrimSpace(payload)) == "null" {
		return nullInputError(reflect.TypeFor[In]())
	}
	if err := json.Unmarshal(payload, in); err != nil {
		return fmt.Errorf("%w: the payload does not fit %v: %w", ErrInvalidJob, reflect.TypeFor[In](), err)
	}
	if err := validate(in); err != nil {
		return fmt.Errorf("%w: the payload is not valid: %w", ErrInvalidJob, err)
	}
	return nil
}

func nullInputError(inputType reflect.Type) error {
	return fmt.Errorf("%w: the payload does not fit %v: it is null", ErrInvalidJob, inputType)
}

// takesNull reports whether null is a value of its own for a type.
func takesNull(t reflect.Type) bool {
	switch t.Kind() { //nolint:exhaustive // the other kinds have no nil
	case reflect.Pointer, reflect.Map, reflect.Slice, reflect.Interface:
		return true
	case reflect.Struct:
		if t.NumField() == 0 {
			return true
		}
	}
	return reflect.PointerTo(t).Implements(reflect.TypeFor[json.Unmarshaler]())
}

// validate calls the Validate method of *in, if there is one.
func validate[In any](in *In) error {
	type validator interface{ Validate() error }
	if v, ok := any(in).(validator); ok {
		return v.Validate()
	}
	v, ok := any(*in).(validator)
	if !ok {
		return nil
	}
	if value := reflect.ValueOf(v); value.Kind() == reflect.Pointer && value.IsNil() {
		return errors.New("it is nil")
	}
	return v.Validate()
}
