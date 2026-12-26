package exyron_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	exyron "github.com/DragonUncaged/exyron-go"
	"github.com/DragonUncaged/exyron-go/memstore"
)

type Resize struct {
	URL   string `json:"url"`
	Width int    `json:"width"`
}

// Validate is called when a job is made, and again before it runs.
func (r Resize) Validate() error {
	if r.Width <= 0 {
		return errors.New("the width must be positive")
	}
	return nil
}

type Resized struct {
	URL string `json:"url"`
}

// ResizeImage would be in a package that both programs import.
var ResizeImage = exyron.NewTask[Resize, Resized]("image.resize", //nolint:gochecknoglobals // a task never changes
	exyron.MaxAttempts(5), exyron.Timeout(20*time.Second))

// resizeImage is an ordinary function.
func resizeImage(ctx context.Context, in Resize) (Resized, error) {
	if err := ctx.Err(); err != nil {
		return Resized{}, err
	}
	return Resized{URL: fmt.Sprintf("%s?w=%d", in.URL, in.Width)}, nil
}

// runAll runs the jobs of a queue until so many have ended.
func runAll(store exyron.Storage, count int, config exyron.WorkerConfig, handle func(*exyron.Worker) error) error {
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	config.Queues = map[string]int{ResizeImage.Queue(): 1}
	config.OnEvent = func(event exyron.Event) {
		switch event.(type) {
		case exyron.JobCompleted, exyron.JobDead:
			if count--; count == 0 {
				stop()
			}
		}
	}
	worker, err := exyron.NewWorker(store, config)
	if err != nil {
		return err
	}
	if err := handle(worker); err != nil {
		return err
	}
	return worker.Run(ctx)
}

func ExampleTask() {
	ctx := context.Background()
	store := memstore.New()

	// The program that adds jobs:
	client, err := exyron.NewClient(store, exyron.ClientConfig{})
	if err != nil {
		panic(err)
	}
	job, err := ResizeImage.Enqueue(ctx, client, Resize{URL: "cat.png", Width: 200}, exyron.Priority(1))
	if err != nil {
		panic(err)
	}
	_, err = ResizeImage.Enqueue(ctx, client, Resize{URL: "cat.png"})
	fmt.Println(err)

	// The program that runs them:
	err = runAll(store, 1, exyron.WorkerConfig{}, func(worker *exyron.Worker) error {
		return exyron.Handle(worker, ResizeImage, resizeImage)
	})
	if err != nil {
		panic(err)
	}

	job, err = client.Job(ctx, job.ID)
	if err != nil {
		panic(err)
	}
	fmt.Println(job.Status, string(job.Result))
	// Output:
	// task "image.resize": invalid job: the input is not valid: the width must be positive
	// completed {"url":"cat.png?w=200"}
}

// Several jobs in one call, of different tasks.
func ExampleClient_Enqueue() {
	client, err := exyron.NewClient(memstore.New(), exyron.ClientConfig{})
	if err != nil {
		panic(err)
	}
	image, err := ResizeImage.NewJob(Resize{URL: "cat.png", Width: 200})
	if err != nil {
		panic(err)
	}
	// A name that is known only at run time, with any input that can be written as JSON.
	mail, err := exyron.NewTask[any, any]("mail.send").NewJob(map[string]any{"to": "ada@example.com"})
	if err != nil {
		panic(err)
	}

	err = client.Enqueue(context.Background(), image, mail)
	fmt.Println(err)

	// Whoever does not know whether that worked adds the same jobs again, one by one.
	for _, job := range []*exyron.Job{image, mail} {
		err := client.Enqueue(context.Background(), job)
		fmt.Println(job.Name, errors.Is(err, exyron.ErrJobExists))
	}
	// Output:
	// <nil>
	// image.resize true
	// mail.send true
}

// A middleware that measures how long each run takes.
func ExampleMiddleware() {
	timed := func(next exyron.Handler) exyron.Handler {
		return func(ctx context.Context, job *exyron.Job) (json.RawMessage, error) {
			start := time.Now()
			result, err := next(ctx, job)
			took := time.Since(start)
			fmt.Printf("%s took less than a minute: %t, error: %v\n", job.Name, took < time.Minute, err)
			return result, err
		}
	}

	store := memstore.New()
	client, err := exyron.NewClient(store, exyron.ClientConfig{})
	if err != nil {
		panic(err)
	}
	if _, err := ResizeImage.Enqueue(context.Background(), client, Resize{URL: "cat.png", Width: 200}); err != nil {
		panic(err)
	}
	config := exyron.WorkerConfig{Middleware: []exyron.Middleware{timed}}
	err = runAll(store, 1, config, func(worker *exyron.Worker) error {
		return exyron.Handle(worker, ResizeImage, resizeImage)
	})
	if err != nil {
		panic(err)
	}
	// Output:
	// image.resize took less than a minute: true, error: <nil>
}

// A middleware that notes in each job who added it, and says what the store answered.
func ExampleEnqueueMiddleware() {
	signed := func(next exyron.EnqueueFunc) exyron.EnqueueFunc {
		return func(ctx context.Context, jobs []*exyron.Job) error {
			for _, job := range jobs {
				job.Meta = json.RawMessage(`{"addedBy":"web"}`)
			}
			err := next(ctx, jobs)
			fmt.Printf("added %d job, error: %v\n", len(jobs), err)
			return err
		}
	}

	client, err := exyron.NewClient(memstore.New(), exyron.ClientConfig{Middleware: []exyron.EnqueueMiddleware{signed}})
	if err != nil {
		panic(err)
	}
	job, err := ResizeImage.Enqueue(context.Background(), client, Resize{URL: "cat.png", Width: 200})
	if err != nil {
		panic(err)
	}
	job, err = client.Job(context.Background(), job.ID)
	if err != nil {
		panic(err)
	}
	fmt.Println(string(job.Meta))
	// Output:
	// added 1 job, error: <nil>
	// {"addedBy":"web"}
}

// A test calls the function directly. If it asks for its job, the test provides one.
func ExampleContextWithJob() {
	charge := func(ctx context.Context, cents int) (string, error) {
		job, ok := exyron.JobFromContext(ctx)
		if !ok {
			return "", errors.New("there is no job")
		}
		return fmt.Sprintf("charged %d under the key %s", cents, job.ID), nil
	}

	ctx := exyron.ContextWithJob(context.Background(), &exyron.Job{ID: "job-1"})
	fmt.Println(charge(ctx, 500))
	// Output: charged 500 under the key job-1 <nil>
}
