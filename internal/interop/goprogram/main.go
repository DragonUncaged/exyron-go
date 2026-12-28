// Command goprogram adds and runs jobs with the Go version of Exyron, as the test beside it says.
// nodeprogram does the same with the Node version.
//
// It reads commands as JSON from its standard input and answers each with one line. In between it
// prints a line for each run of a job and for each pause that its worker notices. It stops when the
// input ends, so it does not outlive the test.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
	"time"

	exyron "github.com/DragonUncaged/exyron-go"
	"github.com/DragonUncaged/exyron-go/redisstore"
)

const queue = "work"

// command is one line of the input. Durations are in milliseconds.
type command struct {
	Do    string    `json:"do"`
	Jobs  []newJob  `json:"jobs"`  // to add or to call
	InRow bool      `json:"inRow"` // to call one job after the other, and not all at once
	IDs   []string  `json:"ids"`   // to read
	Work  behaviour `json:"work"`
}

type newJob struct {
	Name     string          `json:"name"`
	Payload  json.RawMessage `json:"payload"`
	Priority int             `json:"priority"`
	Delay    int             `json:"delay"`
	Attempts int             `json:"attempts"`
	Backoff  int             `json:"backoff"`
	Timeout  int             `json:"timeout"`
}

// behaviour is what a worker does with every job.
type behaviour struct {
	Slots int    `json:"slots"`
	Wait  int    `json:"wait"`
	Fail  string `json:"fail"` // the text of the error, if every run has to fail
	Hang  bool   `json:"hang"`
}

type message struct {
	Reply *reply `json:"reply,omitempty"`
	Run   *run   `json:"run,omitempty"`
	Queue string `json:"queue,omitempty"`
}

type reply struct {
	Error  string   `json:"error,omitempty"`
	IDs    []string `json:"ids,omitempty"`
	Jobs   []job    `json:"jobs,omitempty"`
	Paused bool     `json:"paused,omitempty"`
}

type job struct {
	ID        string          `json:"id"`
	Status    exyron.Status   `json:"status"`
	Attempt   int             `json:"attempt"`
	Result    json.RawMessage `json:"result,omitempty"`
	Error     string          `json:"error,omitempty"`
	Retryable bool            `json:"retryable,omitempty"`
}

type run struct {
	ID      string `json:"id"`
	Attempt int    `json:"attempt"`
	Payload any    `json:"payload"`
}

// values is the payload of the jobs named "typed".
type values struct {
	Text     string            `json:"text"`
	Fraction float64           `json:"fraction"`
	Whole    int64             `json:"whole"`
	List     []string          `json:"list"`
	Object   map[string]string `json:"object"`
	Nothing  *string           `json:"nothing"`
}

func main() {
	if len(os.Args) != 2 {
		fmt.Fprintln(os.Stderr, "usage: goprogram <key prefix>, with the URL of Redis in EXYRON_REDIS_URL")
		os.Exit(2)
	}
	if err := serve(context.Background(), os.Getenv("EXYRON_REDIS_URL"), os.Args[1]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

type program struct {
	store  *redisstore.Store
	client *exyron.Client

	mu     sync.Mutex
	output *json.Encoder
}

func (p *program) print(m message) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if err := p.output.Encode(m); err != nil {
		fmt.Fprintln(os.Stderr, "print:", err)
	}
}

func serve(ctx context.Context, url, prefix string) error {
	store, err := redisstore.Open(ctx, url, redisstore.KeyPrefix(prefix))
	if err != nil {
		return err
	}
	defer func() { _ = store.Close() }()
	client, err := exyron.NewClient(store, exyron.ClientConfig{})
	if err != nil {
		return err
	}
	p := &program{store: store, client: client, output: json.NewEncoder(os.Stdout)}
	p.print(message{Reply: &reply{}}) // The program is ready.

	ctx, stop := context.WithCancel(ctx)
	defer stop()
	var stopped chan error // gets the end of the worker, once there is one
	for input := json.NewDecoder(os.Stdin); ; {
		var c command
		if err := input.Decode(&c); errors.Is(err, io.EOF) {
			break
		} else if err != nil {
			return err
		}
		var answer reply
		switch {
		case c.Do != "work":
			answer, err = p.do(ctx, c)
		case stopped != nil:
			err = errors.New("there is a worker already")
		default:
			var worker *exyron.Worker
			if worker, err = p.worker(c.Work); err == nil {
				stopped = make(chan error, 1)
				go func() { stopped <- worker.Run(ctx) }()
			}
		}
		if err != nil {
			answer.Error = err.Error()
		}
		p.print(message{Reply: &answer})
	}
	if stopped == nil {
		return nil
	}
	stop()
	return <-stopped
}

func (p *program) do(ctx context.Context, c command) (reply, error) {
	switch c.Do {
	case "add":
		return p.add(ctx, c.Jobs)
	case "call":
		return p.call(ctx, c.Jobs, c.InRow)
	case "read":
		return p.read(ctx, c.IDs)
	case "pause":
		_, err := p.client.Pause(ctx, queue)
		return reply{}, err
	case "resume":
		_, err := p.client.Resume(ctx, queue)
		return reply{}, err
	case "paused":
		paused, err := p.client.Paused(ctx, queue)
		return reply{Paused: paused}, err
	default:
		return reply{}, fmt.Errorf("there is no command %q", c.Do)
	}
}

func (p *program) add(ctx context.Context, list []newJob) (reply, error) {
	var r reply
	jobs := make([]*exyron.Job, len(list))
	for i, j := range list {
		var err error
		if j.Name == "typed" {
			jobs[i], err = prepare[values](j)
		} else {
			jobs[i], err = prepare[any](j)
		}
		if err != nil {
			return reply{}, err
		}
		r.IDs = append(r.IDs, jobs[i].ID)
	}
	return r, p.client.Enqueue(ctx, jobs...)
}

func prepare[In any](j newJob) (*exyron.Job, error) {
	var in In
	if err := json.Unmarshal(j.Payload, &in); err != nil {
		return nil, err
	}
	return exyron.NewTask[In, any](j.Name).NewJob(in, options(j)...)
}

func options(j newJob) []exyron.Option {
	options := []exyron.Option{exyron.Queue(queue), exyron.Priority(j.Priority), exyron.Delay(milliseconds(j.Delay))}
	if j.Attempts > 0 {
		options = append(options, exyron.MaxAttempts(j.Attempts), exyron.BackoffKind(exyron.BackoffFixed),
			exyron.BackoffBase(milliseconds(j.Backoff)), exyron.BackoffJitter(false))
	}
	if j.Timeout > 0 {
		options = append(options, exyron.Timeout(milliseconds(j.Timeout)))
	}
	return options
}

// call calls jobs and returns what became of them, in their order. The id is only known for a job
// that died.
func (p *program) call(ctx context.Context, list []newJob, inRow bool) (reply, error) {
	ctx, cancel := context.WithTimeout(ctx, 25*time.Second)
	defer cancel()
	r := reply{Jobs: make([]job, len(list))}
	failures := make([]error, len(list))
	var calls sync.WaitGroup
	for i, j := range list {
		calls.Go(func() {
			if j.Name == "silent" {
				r.Jobs[i], failures[i] = answer[exyron.None](ctx, p.client, j)
			} else {
				r.Jobs[i], failures[i] = answer[any](ctx, p.client, j)
			}
		})
		if inRow {
			calls.Wait()
		}
	}
	calls.Wait()
	return r, errors.Join(failures...)
}

func answer[Out any](ctx context.Context, client *exyron.Client, j newJob) (job, error) {
	var in any
	if err := json.Unmarshal(j.Payload, &in); err != nil {
		return job{}, err
	}
	out, err := exyron.NewTask[any, Out](j.Name).Call(ctx, client, in, options(j)...)
	if err != nil {
		call, called := errors.AsType[*exyron.CallError](err)
		reason, ended := errors.AsType[*exyron.JobError](err)
		if !called || !ended {
			return job{}, err
		}
		return job{ID: call.Job.ID, Status: exyron.StatusDead, Error: reason.Message}, nil
	}
	if _, silent := any(out).(exyron.None); silent {
		return job{Status: exyron.StatusCompleted}, nil
	}
	result, err := json.Marshal(out)
	return job{Status: exyron.StatusCompleted, Result: result}, err
}

func (p *program) read(ctx context.Context, ids []string) (reply, error) {
	var r reply
	for _, id := range ids {
		found, err := p.client.Job(ctx, id)
		if err != nil {
			return reply{}, err
		}
		j := job{ID: found.ID, Status: found.Status, Attempt: found.Attempt, Result: found.Result}
		if found.Error != nil {
			j.Error, j.Retryable = found.Error.Message, found.Error.Retryable
		}
		r.Jobs = append(r.Jobs, j)
	}
	return r, nil
}

// worker returns a worker for four kinds of jobs. "echo" and "typed" return their payload, "silent"
// returns nothing, and "doomed" fails with its payload as the reason.
func (p *program) worker(b behaviour) (*exyron.Worker, error) {
	worker, err := exyron.NewWorker(p.store, exyron.WorkerConfig{
		Queues:          map[string]int{queue: b.Slots},
		ShutdownTimeout: 5 * time.Second,
		OnEvent:         p.tell,
	})
	if err != nil {
		return nil, err
	}
	return worker, errors.Join(
		exyron.Handle(worker, exyron.NewTask[any, any]("echo"), handler[any](p, b)),
		exyron.Handle(worker, exyron.NewTask[values, values]("typed"), handler[values](p, b)),
		exyron.Handle(worker, exyron.NewTask[any, exyron.None]("silent"), exyron.NoResult(func(ctx context.Context, in any) error {
			_, err := handler[any](p, b)(ctx, in)
			return err
		})),
		exyron.Handle(worker, exyron.NewTask[string, exyron.None]("doomed"), exyron.NoResult(func(ctx context.Context, in string) error {
			_, err := handler[string](p, b)(ctx, in)
			return errors.Join(err, errors.New(in))
		})),
	)
}

func handler[In any](p *program, b behaviour) func(context.Context, In) (In, error) {
	return func(ctx context.Context, in In) (In, error) {
		job, ok := exyron.JobFromContext(ctx)
		if !ok {
			return in, errors.New("the handler got no job")
		}
		p.print(message{Run: &run{ID: job.ID, Attempt: job.Attempt, Payload: in}})
		if b.Fail != "" {
			return in, errors.New(b.Fail)
		}
		var done <-chan time.Time // A nil channel is never ready.
		if !b.Hang {
			done = time.After(milliseconds(b.Wait))
		}
		select {
		case <-done:
			return in, nil
		case <-ctx.Done():
			return in, context.Cause(ctx)
		}
	}
}

// tell prints what the test waits for, and all else for whoever looks into a test that failed.
func (p *program) tell(event exyron.Event) {
	switch event.(type) {
	case exyron.QueuePaused:
		p.print(message{Queue: "paused"})
	case exyron.QueueResumed:
		p.print(message{Queue: "resumed"})
	default:
		fmt.Fprintf(os.Stderr, "%T %+v\n", event, event)
	}
}

func milliseconds(n int) time.Duration { return time.Duration(n) * time.Millisecond }
