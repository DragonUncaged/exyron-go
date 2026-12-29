package rpc

import (
	"context"
	"errors"
	"fmt"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"

	"github.com/DragonUncaged/exyron-go"
	"github.com/DragonUncaged/exyron-go/rpc/queuev1"
)

// service is the ClientService of the definition, on top of a client of the library.
//
// It embeds the interface with which the generated code lets a server go without the methods it
// does not have. That is on purpose: a method that is added to the definition and not written
// here must not compile.
type service struct {
	queuev1.UnsafeClientServiceServer

	client   *exyron.Client
	waiting  *calls // the calls that wait for a job
	maxBatch int
	onError  func(ctx context.Context, err error)
}

// caller returns who makes the call. Every method starts with it, or with adder. The server
// signs the caller in before the method runs, so that one is missing only if the service is used
// without the server, and then no call is let in.
func caller(ctx context.Context) (Identity, error) {
	identity, ok := IdentityFromContext(ctx)
	if !ok {
		return Identity{}, notSignedIn()
	}
	return identity, nil
}

// adder returns who makes the call, if that caller may add jobs.
func adder(ctx context.Context) (Identity, error) {
	identity, err := caller(ctx)
	if err != nil {
		return Identity{}, err
	}
	if !identity.CanEnqueue {
		return Identity{}, notAllowed("the caller may not add jobs")
	}
	return identity, nil
}

// newJob makes a job of the request for a caller that may add it. place is where the job is in
// the request.
func newJob(identity Identity, in *queuev1.NewJob, place string) (*exyron.Job, error) {
	job, wrong := build(in)
	if wrong != nil {
		return nil, refused(wrong.under(place), wrong.err)
	}
	if !identity.allows(job.Queue) {
		return nil, notAllowed("the caller may not use the queue %q", job.Queue)
	}
	return job, nil
}

// Enqueue implements the method of the definition.
func (s *service) Enqueue(ctx context.Context, request *queuev1.EnqueueRequest) (*queuev1.EnqueueResponse, error) {
	identity, err := adder(ctx)
	if err != nil {
		return nil, err
	}
	job, err := newJob(identity, request.GetJob(), "job")
	if err != nil {
		return nil, err
	}
	if err := s.client.Enqueue(ctx, job); err != nil {
		return nil, s.storeFailed(ctx, err, job.ID)
	}
	return &queuev1.EnqueueResponse{JobId: job.ID}, nil
}

// EnqueueBatch implements the method of the definition.
func (s *service) EnqueueBatch(ctx context.Context, request *queuev1.EnqueueBatchRequest) (*queuev1.EnqueueBatchResponse, error) {
	identity, err := adder(ctx)
	if err != nil {
		return nil, err
	}
	if count := len(request.GetJobs()); count > s.maxBatch {
		return nil, failure(codes.ResourceExhausted, &queuev1.ErrorDetail{Reason: queuev1.ErrorReason_ERROR_REASON_BATCH_TOO_LARGE},
			"the request has %d jobs, and the server takes %d in one call", count, s.maxBatch)
	}
	jobs := make([]*exyron.Job, len(request.GetJobs()))
	for i, in := range request.GetJobs() {
		if jobs[i], err = newJob(identity, in, fmt.Sprintf("jobs[%d]", i)); err != nil {
			return nil, err
		}
	}
	err = s.client.Enqueue(ctx, jobs...)
	// The IDs are read after the client had the jobs, since a middleware of it may change them.
	ids := make([]string, len(jobs))
	for i, job := range jobs {
		ids[i] = job.ID
	}
	if err != nil {
		return nil, s.storeFailed(ctx, err, ids...)
	}
	return &queuev1.EnqueueBatchResponse{JobIds: ids}, nil
}

// Call implements the method of the definition.
func (s *service) Call(ctx context.Context, request *queuev1.CallRequest) (*queuev1.CallResponse, error) {
	identity, err := adder(ctx)
	if err != nil {
		return nil, err
	}
	job, err := newJob(identity, request.GetJob(), "job")
	if err != nil {
		return nil, err
	}
	// The call takes its place among the waiting ones before the job is added, so that a call for
	// which there is no room, or which comes while the server stops, adds nothing.
	waiting, leave, err := s.wait(ctx)
	if err != nil {
		return nil, err
	}
	defer leave()
	if err := s.client.Enqueue(ctx, job); err != nil {
		return nil, s.storeFailed(ctx, err, job.ID)
	}
	if len(job.ID) <= maxStatusIDs {
		// From here on the caller can find the job again, whatever becomes of this call. If the
		// header cannot be sent, the call has ended already, and nobody is left to tell.
		_ = grpc.SendHeader(ctx, metadata.Pairs(JobIDHeader, job.ID))
	}
	done, err := s.client.Await(waiting, job.ID)
	if err != nil {
		return nil, s.waitFailed(ctx, waiting, err, job.ID)
	}
	result, err := ended(done)
	if err != nil {
		return nil, err
	}
	return &queuev1.CallResponse{JobId: job.ID, ResultJson: result}, nil
}

// AwaitJob implements the method of the definition.
func (s *service) AwaitJob(ctx context.Context, request *queuev1.AwaitJobRequest) (*queuev1.AwaitJobResponse, error) {
	// The job is read before the wait starts. A caller that may not use its queue is told at once
	// that there is no such job, as for an ID that nobody has. If it had to wait first, the wait
	// would tell it that the job is there.
	job, err := s.read(ctx, request.GetJobId())
	if err != nil {
		return nil, err
	}
	if !job.Status.Ended() {
		waiting, leave, err := s.wait(ctx)
		if err != nil {
			return nil, err
		}
		defer leave()
		if job, err = s.client.Await(waiting, job.ID); err != nil {
			return nil, s.waitFailed(ctx, waiting, err, request.GetJobId())
		}
	}
	result, err := ended(job)
	if err != nil {
		return nil, err
	}
	return &queuev1.AwaitJobResponse{ResultJson: result}, nil
}

// GetJob implements the method of the definition.
func (s *service) GetJob(ctx context.Context, request *queuev1.GetJobRequest) (*queuev1.GetJobResponse, error) {
	job, err := s.read(ctx, request.GetJobId())
	if err != nil {
		return nil, err
	}
	return &queuev1.GetJobResponse{Job: jobOf(job)}, nil
}

// read returns a job for a caller that may use its queue.
func (s *service) read(ctx context.Context, id string) (*exyron.Job, error) {
	identity, err := caller(ctx)
	if err != nil {
		return nil, err
	}
	if id == "" {
		return nil, notFound(id) // no job has an empty ID, so the store need not be asked
	}
	job, err := s.client.Job(ctx, id)
	if err != nil {
		return nil, s.storeFailed(ctx, err, id)
	}
	if !identity.allows(job.Queue) {
		return nil, notFound(id)
	}
	return job, nil
}

// wait lets a call in that is going to wait for a job. It returns the context to wait with,
// which ends when the server stops, with errStopping as its cause. Unless it returns an error,
// the caller has to call leave.
func (s *service) wait(ctx context.Context) (waiting context.Context, leave func(), err error) {
	waiting, cancel := context.WithCancelCause(ctx)
	left, err := s.waiting.enter(cancel)
	switch {
	case errors.Is(err, errStopping):
		cancel(nil)
		return nil, nil, stopping()
	case err != nil:
		cancel(nil)
		return nil, nil, tooManyWaiting(s.waiting.limit)
	}
	return waiting, func() {
		left()
		cancel(nil)
	}, nil
}
