package rpc

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/DragonUncaged/exyron-go"
	"github.com/DragonUncaged/exyron-go/rpc/queuev1"
)

// workers is the WorkerService of the definition, on top of a store. Programs that do not reach
// the store run jobs through it: they fetch jobs, renew their claims, and say what happened in
// each run. What becomes of a job then is decided here, by the rules of the library.
//
// Like service, it embeds the interface that keeps a method of the definition from being left
// out.
type workers struct {
	queuev1.UnsafeWorkerServiceServer
	reporter

	store    exyron.Storage // nil if the server is not set up for workers
	waiter   exyron.Waiter  // the store, if it can wait for jobs
	keeper   *keeper        // learns from the calls which queues have workers
	fetching *calls         // the calls of FetchJobs that wait
	waits    *pending       // what the server waits for when it stops
	maxJobs  int
	maxWait  time.Duration
	maxRenew int
}

// worker returns who makes the call, if that caller may run jobs. Every method starts with it.
// A server that is not set up for workers says so to every caller that it knows, whatever that
// caller may do.
func (w *workers) worker(ctx context.Context) (Identity, error) {
	identity, err := caller(ctx)
	if err != nil {
		return Identity{}, err
	}
	if w.store == nil {
		return Identity{}, notServed()
	}
	if !identity.CanWork {
		return Identity{}, notAllowed("the caller may not run jobs")
	}
	return identity, nil
}

// checkQueue checks a queue that a request names for a caller that may run jobs. field is where
// the queue is in the request.
func checkQueue(identity Identity, queue, field string) error {
	if queue == "" {
		return invalid(field, "the queue is missing")
	}
	if err := exyron.CheckQueue(queue); err != nil {
		return invalid(field, "%v", err)
	}
	if !identity.allows(queue) {
		return notAllowed("the caller may not use the queue %q", queue)
	}
	return nil
}

// claimOf checks a claim of a request, and returns it as a store takes it. field is where the
// claim is in the request.
func claimOf(identity Identity, in *queuev1.Claim, field string) (exyron.Claim, error) {
	switch {
	case in == nil:
		return exyron.Claim{}, invalid(field, "the claim is missing")
	case in.GetJobId() == "":
		return exyron.Claim{}, invalid(field+".job_id", "a claim needs the id of its job")
	case in.GetToken() == "":
		return exyron.Claim{}, invalid(field+".token", "a claim needs its token")
	}
	if err := checkQueue(identity, in.GetQueue(), field+".queue"); err != nil {
		return exyron.Claim{}, err
	}
	return exyron.Claim{Job: &exyron.Job{ID: in.GetJobId(), Queue: in.GetQueue()}, Token: in.GetToken()}, nil
}

// held reads the job of a claim. It reports false if the claim names a job that the store does
// not have, or another queue than the one that job is in. The caller then has no such claim,
// whatever its token is, and the store is not asked about it.
//
// The server finds that out itself and does not leave it to the store. It needs the job anyway,
// for the rules of a run that failed, and the store can be one of somebody else, which need not
// know such a claim. The two stores of this library take a claim that names another queue for one
// that the caller does not have when they renew it or give its job back, and do not use the queue
// of a claim when they end it with an outcome.
//
// The keeper learns of the queue here. If it looks after as many queues as it may, it does not
// learn of one more, and the claim is renewed or ended all the same: its job exists, and its
// worker has to be able to keep it and to end it.
func (w *workers) held(ctx context.Context, claim exyron.Claim) (*exyron.Job, bool, error) {
	job, err := w.store.Job(ctx, claim.Job.ID)
	switch {
	case errors.Is(err, exyron.ErrJobNotFound):
		return nil, false, nil
	case err != nil:
		return nil, false, err
	case job.Queue != claim.Job.Queue:
		return nil, false, nil
	}
	w.keeper.keep(job.Queue)
	return job, true, nil
}

// FetchJobs implements the method of the definition.
func (w *workers) FetchJobs(ctx context.Context, request *queuev1.FetchJobsRequest) (*queuev1.FetchJobsResponse, error) {
	identity, err := w.worker(ctx)
	if err != nil {
		return nil, err
	}
	queue := request.GetQueue()
	if err := checkQueue(identity, queue, "queue"); err != nil {
		return nil, err
	}
	if request.GetMaxJobs() < 1 {
		return nil, invalid("max_jobs", "a worker needs room for at least one job, not for %d", request.GetMaxJobs())
	}
	limit := min(int(request.GetMaxJobs()), w.maxJobs)
	wait, err := waitOf(request.GetWait(), w.maxWait)
	if err != nil {
		return nil, invalid("wait", "%v", err)
	}

	// A queue that the server cannot look after hands out nothing here. The server would not put
	// back the jobs of a worker of it that is gone, and cannot know whether another program does.
	if !w.keeper.keep(queue) {
		return nil, tooManyQueues(w.keeper.limit)
	}

	// Run waits for this call when the server stops, also if its caller has left: it may still
	// have jobs to give back.
	w.waits.begin()
	defer w.waits.end()

	var claims []exyron.Claim
	stopped := false
	if wait <= 0 {
		claims, err = w.store.Claim(ctx, queue, limit)
	} else {
		waiting, cancel := context.WithCancelCause(ctx)
		defer cancel(nil)
		leave, full := w.fetching.enter(cancel)
		switch {
		case errors.Is(full, errStopping):
			return nil, stopping()
		case full != nil:
			return nil, tooManyFetching(w.fetching.limit)
		}
		defer leave()
		claims, err = w.await(waiting, queue, limit, wait)
		stopped = errors.Is(context.Cause(waiting), errStopping)
	}

	switch {
	case len(claims) > 0 && ctx.Err() != nil:
		// The caller is gone, so the response would reach nobody.
		w.giveBack(ctx, claims)
		return nil, left(ctx)
	case len(claims) > 0:
		return &queuev1.FetchJobsResponse{Assignments: assignments(claims)}, nil
	case ctx.Err() != nil:
		return nil, left(ctx)
	case err != nil:
		return nil, w.storeFailed(ctx, err)
	case stopped:
		return nil, stopping()
	}
	return &queuev1.FetchJobsResponse{}, nil
}

// waitOf returns how long a FetchJobs waits, which is the time of its request or most if that is
// shorter. It refuses a time that is not well made, and a negative one.
func waitOf(d *durationpb.Duration, most time.Duration) (time.Duration, error) {
	if d == nil {
		return 0, nil
	}
	if err := d.CheckValid(); err != nil {
		return 0, fmt.Errorf("the time to wait cannot be used: %w", err)
	}
	wait := d.AsDuration() // the longest time that Go has, if it is longer than that
	if wait < 0 {
		return 0, fmt.Errorf("the time to wait is negative: %v", wait)
	}
	return min(wait, most), nil
}

// await claims jobs of a queue, and waits for up to wait if none is ready. It returns no jobs and
// no error if none came in that time, and also if ctx ended before, which the caller finds out
// from ctx.
//
// With a store that can wait for jobs, that is one call of it. Any other store is asked again
// and again, after pauses that grow from a tenth of a second to a second, as a worker of the
// library asks it.
func (w *workers) await(ctx context.Context, queue string, limit int, wait time.Duration) ([]exyron.Claim, error) {
	ctx, cancel := context.WithTimeout(ctx, wait)
	defer cancel()
	if w.waiter != nil {
		claims, err := w.waiter.ClaimWait(ctx, queue, limit)
		if err != nil && ctx.Err() != nil && !errors.Is(err, exyron.ErrFormatMismatch) && !errors.Is(err, exyron.ErrStoreClosed) {
			return nil, nil // No job came until the time was up, the caller left or the server stopped.
		}
		return claims, err
	}
	var idle pauses
	for {
		claims, err := w.store.Claim(ctx, queue, limit)
		if len(claims) > 0 {
			return claims, nil
		}
		if err != nil && ctx.Err() == nil {
			return nil, err
		}
		if !rest(ctx, min(idle.next(), time.Second), nil) {
			return nil, nil
		}
	}
}

// giveBack releases jobs that were claimed for a caller that has left. They cost no attempt. If
// the store does not take them, they stay claimed until they are put back like the jobs of a
// worker that is gone.
func (w *workers) giveBack(ctx context.Context, claims []exyron.Claim) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), storeCallLimit)
	defer cancel()
	if _, err := w.store.Release(ctx, claims, false); err != nil {
		w.report(ctx, fmt.Errorf("give back %d jobs of the queue %q, which were claimed for a caller that left: %w",
			len(claims), claims[0].Job.Queue, err))
	}
}

// assignments returns claimed jobs as the service sends them. The two times are those of the
// storage format, which every program keeps that works for a queue.
func assignments(claims []exyron.Claim) []*queuev1.Assignment {
	out := make([]*queuev1.Assignment, len(claims))
	for i, claim := range claims {
		out[i] = &queuev1.Assignment{
			Job:        jobOf(claim.Job),
			Claim:      &queuev1.Claim{JobId: claim.Job.ID, Queue: claim.Job.Queue, Token: claim.Token},
			RenewEvery: durationpb.New(exyron.ConfirmEvery),
			LostAfter:  durationpb.New(exyron.RecoverAfter),
		}
	}
	return out
}

// RenewJobs implements the method of the definition.
func (w *workers) RenewJobs(ctx context.Context, request *queuev1.RenewJobsRequest) (*queuev1.RenewJobsResponse, error) {
	identity, err := w.worker(ctx)
	if err != nil {
		return nil, err
	}
	if count := len(request.GetClaims()); count > w.maxRenew {
		return nil, failure(codes.ResourceExhausted, &queuev1.ErrorDetail{Reason: queuev1.ErrorReason_ERROR_REASON_BATCH_TOO_LARGE},
			"the request has %d claims, and the server takes %d in one call", count, w.maxRenew)
	}
	// All claims are checked before the first one goes to the store.
	claims := make([]exyron.Claim, len(request.GetClaims()))
	ids := make([]string, len(claims))
	for i, in := range request.GetClaims() {
		if claims[i], err = claimOf(identity, in, fmt.Sprintf("claims[%d]", i)); err != nil {
			return nil, err
		}
		ids[i] = claims[i].Job.ID
	}
	var lost []string
	checked := make([]exyron.Claim, 0, len(claims))
	for _, claim := range claims {
		_, ok, err := w.held(ctx, claim)
		switch {
		case err != nil:
			return nil, w.storeFailed(ctx, err, ids...)
		case ok:
			checked = append(checked, claim)
		default:
			lost = append(lost, claim.Job.ID)
		}
	}
	if len(checked) > 0 {
		gone, err := w.store.Confirm(ctx, checked)
		if err != nil {
			return nil, w.storeFailed(ctx, err, ids...)
		}
		lost = append(lost, gone...)
	}
	return &queuev1.RenewJobsResponse{LostJobIds: lost}, nil
}

// FinishJob implements the method of the definition.
func (w *workers) FinishJob(ctx context.Context, request *queuev1.FinishJobRequest) (*queuev1.FinishJobResponse, error) {
	identity, err := w.worker(ctx)
	if err != nil {
		return nil, err
	}
	outcome := request.GetOutcome()
	if outcome == nil {
		return nil, invalid("outcome", "the outcome is missing")
	}
	claim, err := claimOf(identity, outcome.GetClaim(), "outcome.claim")
	if err != nil {
		return nil, err
	}
	// What the request says is checked before the store is asked anything, so that a request that
	// is refused leaves the claim as it is.
	var (
		result json.RawMessage
		cause  error
	)
	switch said := outcome.GetResult().(type) {
	case *queuev1.Outcome_Success:
		result = said.Success.GetResultJson()
		if err := exyron.CheckResult(result); err != nil {
			return nil, invalid("outcome.success.result_json", "%v", err)
		}
	case *queuev1.Outcome_Failure:
		if cause, err = causeOf(said.Failure); err != nil {
			return nil, err
		}
	case *queuev1.Outcome_Release:
	default:
		return nil, invalid("outcome.result", "an outcome needs a success, a failure or a release")
	}

	job, ok, err := w.held(ctx, claim)
	switch {
	case err != nil:
		return nil, w.storeFailed(ctx, err, claim.Job.ID)
	case !ok:
		return &queuev1.FinishJobResponse{State: queuev1.OutcomeState_OUTCOME_STATE_CLAIM_LOST}, nil
	}
	response := &queuev1.FinishJobResponse{State: queuev1.OutcomeState_OUTCOME_STATE_STORED}
	switch said := outcome.GetResult().(type) {
	case *queuev1.Outcome_Success:
		err = w.store.Complete(ctx, claim, result)
		response.JobStatus = queuev1.JobStatus_JOB_STATUS_COMPLETED
	case *queuev1.Outcome_Failure:
		// The job was read while the claim held, if it still holds: a job is not changed between
		// its claim and the end of that. So these are the rules of the run that failed.
		next := exyron.FailureAfter(job, cause)
		err = w.store.Fail(ctx, claim, next)
		response.JobStatus = statusOf(next.Status)
		if next.Status == exyron.StatusPending {
			response.RetryDelay = durationpb.New(next.Delay)
		}
	case *queuev1.Outcome_Release:
		var back []string
		back, err = w.store.Release(ctx, []exyron.Claim{claim}, said.Release.GetStarted())
		if err == nil && !slices.Contains(back, claim.Job.ID) {
			err = exyron.ErrClaimLost
		}
		response.JobStatus = queuev1.JobStatus_JOB_STATUS_PENDING
	}
	switch {
	case errors.Is(err, exyron.ErrClaimLost):
		return &queuev1.FinishJobResponse{State: queuev1.OutcomeState_OUTCOME_STATE_CLAIM_LOST}, nil
	case err != nil:
		return nil, w.storeFailed(ctx, err, claim.Job.ID)
	}
	return response, nil
}

// causeOf returns the error that a handler of a Go program would have returned for a failure, so
// that the library decides about it as about one of those: an error, one that [exyron.Permanent]
// made, or one that [exyron.RetryAfter] made. refused is the status for a failure that cannot be
// used.
func causeOf(in *queuev1.Failure) (cause, refused error) {
	cause = errors.New(in.GetMessage())
	switch after := in.GetRetryAfter(); {
	case after != nil && in.GetPermanent():
		return nil, invalid("outcome.failure.retry_after", "a failure cannot be permanent and ask for another run")
	case after != nil:
		delay, err := duration(after)
		if err != nil {
			return nil, invalid("outcome.failure.retry_after", "%v", err)
		}
		if delay < 0 {
			return nil, invalid("outcome.failure.retry_after", "the time until the next run is negative: %v", delay)
		}
		if in.GetMessage() == "" {
			return exyron.RetryAfter(delay, nil), nil // The job keeps the error that it had.
		}
		return exyron.RetryAfter(delay, cause), nil
	case in.GetPermanent():
		return exyron.Permanent(cause), nil
	}
	return cause, nil
}

// invalid is the status for a request of the WorkerService that cannot be used. field names what
// is wrong with it.
func invalid(field, format string, args ...any) error {
	return failure(codes.InvalidArgument, &queuev1.ErrorDetail{
		Reason: queuev1.ErrorReason_ERROR_REASON_INVALID_REQUEST,
		Field:  field,
	}, "%s: %s", field, fmt.Sprintf(format, args...))
}

// notServed is the status for a call of the WorkerService at a server that is not set up for
// workers.
func notServed() error {
	return failure(codes.Unimplemented, &queuev1.ErrorDetail{Reason: queuev1.ErrorReason_ERROR_REASON_WORKERS_NOT_SERVED},
		"this server is not set up for programs that run jobs")
}

// tooManyFetching is the status for a FetchJobs that would have to wait while no more may.
func tooManyFetching(limit int) error {
	return failure(codes.ResourceExhausted, &queuev1.ErrorDetail{Reason: queuev1.ErrorReason_ERROR_REASON_TOO_MANY_WAITING},
		"%d calls wait for jobs to run already, and the server lets no more wait; ask again later, or without a time to wait", limit)
}

// tooManyQueues is the status for a FetchJobs for a queue that the server does not look after
// while it looks after as many queues as it may.
func tooManyQueues(limit int) error {
	return failure(codes.ResourceExhausted, &queuev1.ErrorDetail{Reason: queuev1.ErrorReason_ERROR_REASON_TOO_MANY_QUEUES},
		"the server looks after %d queues for workers already, and takes no other one; ask another server, or ask again later", limit)
}

// left is the status for a caller that stopped waiting before its jobs were handed out. Hardly a
// caller sees it, since it is gone.
func left(ctx context.Context) error {
	return failure(status.FromContextError(ctx.Err()).Code(), &queuev1.ErrorDetail{Reason: queuev1.ErrorReason_ERROR_REASON_WAIT_ENDED},
		"the caller stopped waiting before jobs were handed out to it")
}
