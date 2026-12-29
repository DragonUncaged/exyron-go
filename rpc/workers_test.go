package rpc

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/DragonUncaged/exyron-go"
	"github.com/DragonUncaged/exyron-go/memstore"
	"github.com/DragonUncaged/exyron-go/rpc/queuev1"
)

// TestWorkerRunsACall is the whole way of a job through a worker that reaches only the server: a
// caller calls a job and waits, the worker fetches it, runs it and says that it succeeded, and
// the caller gets the result.
func TestWorkerRunsACall(t *testing.T) {
	b := startWorkers(t, nil)
	ctx := as(within(t), "writer")
	type answer struct {
		response *queuev1.CallResponse
		err      error
	}
	called := make(chan answer, 1)
	go func() {
		response, err := b.client.Call(ctx, &queuev1.CallRequest{Job: mail(func(job *queuev1.NewJob) {
			job.Options.MaxAttempts = new(int32(5))
			job.Options.Timeout = durationpb.New(90 * time.Second)
		})})
		called <- answer{response, err}
	}()

	got := b.one()
	job, claim := got.GetJob(), got.GetClaim()
	if job.GetName() != "send" || job.GetQueue() != "mail" || string(job.GetPayloadJson()) != `{"to":"Ada"}` ||
		job.GetStatus() != queuev1.JobStatus_JOB_STATUS_ACTIVE || job.GetAttempt() != 1 || job.GetMaxAttempts() != 5 ||
		job.GetTimeout().AsDuration() != 90*time.Second {
		t.Errorf("the job of the assignment is %v", job)
	}
	if stored := jobOf(b.stored(job.GetId())); !proto.Equal(job, stored) {
		t.Errorf("the job of the assignment is %v, and the store has %v", job, stored)
	}
	if claim.GetJobId() != job.GetId() || claim.GetQueue() != "mail" || claim.GetToken() == "" {
		t.Errorf("the claim of the assignment is %v, for the job %q", claim, job.GetId())
	}
	// The two times are those of the storage format.
	if every, after := got.GetRenewEvery().AsDuration(), got.GetLostAfter().AsDuration(); every != 20*time.Second || after != 60*time.Second {
		t.Errorf("the worker is told to renew every %v, and that the claim is lost after %v", every, after)
	}
	if n := b.server.waiting.count(); n != 1 {
		t.Errorf("%d calls wait while the job runs, want the one that called it", n)
	}

	done := b.finish(succeeded(claim, `{"sent":true}`))
	if done.GetState() != queuev1.OutcomeState_OUTCOME_STATE_STORED || done.GetJobStatus() != queuev1.JobStatus_JOB_STATUS_COMPLETED || done.RetryDelay != nil {
		t.Errorf("FinishJob returned %v", done)
	}
	result := <-called
	if result.err != nil || string(result.response.GetResultJson()) != `{"sent":true}` || result.response.GetJobId() != job.GetId() {
		t.Errorf("the call returned %v, %v", result.response, result.err)
	}
	if stored := b.stored(job.GetId()); stored.Status != exyron.StatusCompleted || string(stored.Result) != `{"sent":true}` || stored.Attempt != 1 {
		t.Errorf("after the run the job is stored as %+v", stored)
	}

	// The claim ended with its outcome. A second outcome is not stored, and changes nothing.
	again := b.finish(failed(claim, &queuev1.Failure{Message: "too late"}))
	if again.GetState() != queuev1.OutcomeState_OUTCOME_STATE_CLAIM_LOST || again.GetJobStatus() != queuev1.JobStatus_JOB_STATUS_UNSPECIFIED || again.RetryDelay != nil {
		t.Errorf("FinishJob for a claim that has ended returned %v", again)
	}
	if stored := b.stored(job.GetId()); stored.Status != exyron.StatusCompleted || stored.Error != nil {
		t.Errorf("after a second outcome the job is stored as %+v", stored)
	}
	if more := b.ready(10); len(more) != 0 {
		t.Errorf("after the run %d jobs are handed out", len(more))
	}
}

// TestFetchJobs checks what a worker gets when it asks for jobs, and how long it waits.
func TestFetchJobs(t *testing.T) {
	t.Run("nothing is ready", func(t *testing.T) {
		b := startWorkers(t, nil)
		began := time.Now()
		if got := b.ready(5); len(got) != 0 {
			t.Errorf("FetchJobs on an empty queue returned %d jobs", len(got))
		}
		if took := time.Since(began); took > 2*time.Second {
			t.Errorf("FetchJobs without a time to wait took %v", took)
		}
		if b.remote.count("Claim") != 1 || b.remote.count("ClaimWait") != 0 {
			t.Errorf("the store was asked %d times for jobs and %d times to wait for them, want once and never",
				b.remote.count("Claim"), b.remote.count("ClaimWait"))
		}
	})

	t.Run("as many jobs as the worker has room for, and no more than the server allows", func(t *testing.T) {
		b := startWorkers(t, func(config *Config) { config.MaxFetchJobs = 2 })
		ids := []string{b.add(mail()), b.add(mail()), b.add(mail()), b.add(mail())}
		first := b.ready(1)
		if len(first) != 1 || first[0].GetJob().GetId() != ids[0] {
			t.Fatalf("a worker with room for one job got %v, want the job that was added first", first)
		}
		second := b.ready(50)
		if len(second) != 2 || second[0].GetJob().GetId() != ids[1] || second[1].GetJob().GetId() != ids[2] {
			t.Fatalf("a worker with room for 50 jobs got %v from a server that hands out two at once", second)
		}
		if second[0].GetClaim().GetToken() == second[1].GetClaim().GetToken() {
			t.Error("two jobs were handed out with the same token")
		}
		if job := b.stored(ids[3]); job.Status != exyron.StatusPending {
			t.Errorf("the job for which no worker had room is %s", job.Status)
		}
	})

	for name, wrap := range map[string]func(*faulty) exyron.Storage{
		"a store that tells when a job arrives": nil,
		"a store that has to be asked":          func(store *faulty) exyron.Storage { return polled{store} },
	} {
		t.Run("a worker waits for a job with "+name, func(t *testing.T) {
			b := setup{workers: true, wrap: wrap}.start(t)
			answer := b.fetchLater(as(within(t), "worker"), 3)
			waitFor(t, "the worker waits", func() bool { return b.server.fetching.count() == 1 })
			id := b.add(mail())
			got := <-answer
			if got.err != nil || len(got.jobs) != 1 || got.jobs[0].GetJob().GetId() != id {
				t.Fatalf("the worker that waited got %v, %v, want the job %q", got.jobs, got.err, id)
			}
			if b.server.fetching.count() != 0 {
				t.Errorf("%d calls still count as waiting", b.server.fetching.count())
			}
			waits, asks := b.remote.count("ClaimWait"), b.remote.count("Claim")
			if wrap == nil && (waits != 1 || asks != 0) {
				t.Errorf("the store was asked %d times to wait for jobs, and %d times for jobs, want once and never", waits, asks)
			}
			if wrap != nil && (waits != 0 || asks < 1) {
				t.Errorf("the store that cannot wait was asked %d times to wait for jobs, and %d times for jobs", waits, asks)
			}

			// A wait ends without a job when its time is up.
			began := time.Now()
			response, err := b.worker.FetchJobs(as(within(t), "worker"), &queuev1.FetchJobsRequest{
				Queue: "mail", MaxJobs: 1, Wait: durationpb.New(150 * time.Millisecond),
			})
			if err != nil || len(response.GetAssignments()) != 0 {
				t.Errorf("a wait for which no job came returned %v, %v", response, err)
			}
			if took := time.Since(began); took < 150*time.Millisecond || took > 5*time.Second {
				t.Errorf("a wait of 150ms took %v", took)
			}
		})
	}

	t.Run("the server waits no longer than it allows", func(t *testing.T) {
		b := startWorkers(t, func(config *Config) { config.MaxFetchWait = 150 * time.Millisecond })
		for _, wait := range []*durationpb.Duration{durationpb.New(time.Hour), {Seconds: 300_000_000_000}} {
			began := time.Now()
			response, err := b.worker.FetchJobs(as(within(t), "worker"), &queuev1.FetchJobsRequest{Queue: "mail", MaxJobs: 1, Wait: wait})
			if err != nil || len(response.GetAssignments()) != 0 {
				t.Errorf("a wait of %v returned %v, %v", wait, response, err)
			}
			if took := time.Since(began); took < 150*time.Millisecond || took > 5*time.Second {
				t.Errorf("a wait of %v at a server that waits for 150ms took %v", wait, took)
			}
		}
	})

	t.Run("a request that cannot be used", func(t *testing.T) {
		b := startWorkers(t, nil)
		b.add(mail())
		for field, request := range map[string]*queuev1.FetchJobsRequest{
			"queue":    {MaxJobs: 1},
			"max_jobs": {Queue: "mail"},
			"wait":     {Queue: "mail", MaxJobs: 1, Wait: durationpb.New(-time.Second)},
		} {
			_, err := b.worker.FetchJobs(as(within(t), "worker"), request)
			detail := wantStatus(t, err, codes.InvalidArgument, queuev1.ErrorReason_ERROR_REASON_INVALID_REQUEST)
			if detail.GetField() != field {
				t.Errorf("the status for %v names the field %q, want %q", request, detail.GetField(), field)
			}
		}
		for name, request := range map[string]*queuev1.FetchJobsRequest{
			"room for less than no job":      {Queue: "mail", MaxJobs: -3},
			"a time that is not well made":   {Queue: "mail", MaxJobs: 1, Wait: &durationpb.Duration{Seconds: 1, Nanos: -5}},
			"a queue that no queue can be":   {Queue: "lock", MaxJobs: 1},
			"a time that no duration can be": {Queue: "mail", MaxJobs: 1, Wait: &durationpb.Duration{Seconds: 400_000_000_000}},
		} {
			_, err := b.worker.FetchJobs(as(within(t), "all"), request)
			if status.Code(err) != codes.InvalidArgument {
				t.Errorf("with %s, FetchJobs returned %v", name, err)
				continue
			}
			wantStatus(t, err, codes.InvalidArgument, queuev1.ErrorReason_ERROR_REASON_INVALID_REQUEST)
		}
		if n := b.remote.count(); n != 0 {
			t.Errorf("requests that cannot be used made the server ask the store %d times", n)
		}
	})
}

// TestFinishJob checks the outcomes that say that a run succeeded, and the requests that are
// refused: those leave the claim as it is.
func TestFinishJob(t *testing.T) {
	b := startWorkers(t, nil)

	for name, result := range map[string][]byte{
		"a success without a result":   nil,
		"a success with an empty one":  {},
		"a success with a result":      []byte(`[1,"two",null]`),
		"a success with the JSON null": []byte(`null`),
	} {
		got := b.run()
		done := b.finish(&queuev1.Outcome{Claim: got.GetClaim(), Result: &queuev1.Outcome_Success{Success: &queuev1.Success{ResultJson: result}}})
		if done.GetState() != queuev1.OutcomeState_OUTCOME_STATE_STORED || done.GetJobStatus() != queuev1.JobStatus_JOB_STATUS_COMPLETED {
			t.Errorf("%s: FinishJob returned %v", name, done)
		}
		stored := b.stored(got.GetJob().GetId())
		if stored.Status != exyron.StatusCompleted || string(stored.Result) != string(result) || stored.CompletedAt.IsZero() {
			t.Errorf("%s: the job is stored as %+v", name, stored)
		}
		read, err := b.client.GetJob(as(within(t), "reader"), &queuev1.GetJobRequest{JobId: stored.ID})
		if err != nil || (len(result) == 0) != (read.GetJob().ResultJson == nil) || string(read.GetJob().GetResultJson()) != string(result) {
			t.Errorf("%s: GetJob returned %v, %v", name, read, err)
		}
	}

	// Requests that are refused. Each is for a claim that holds.
	got := b.run()
	claim := got.GetClaim()
	with := func(change func(*queuev1.Claim)) *queuev1.Claim {
		changed, _ := proto.Clone(claim).(*queuev1.Claim)
		change(changed)
		return changed
	}
	asked := b.remote.count()
	for name, c := range map[string]struct {
		outcome *queuev1.Outcome
		field   string
	}{
		"no outcome":         {nil, "outcome"},
		"no claim":           {&queuev1.Outcome{Result: &queuev1.Outcome_Success{Success: &queuev1.Success{}}}, "outcome.claim"},
		"no id of the job":   {succeeded(with(func(c *queuev1.Claim) { c.JobId = "" }), `1`), "outcome.claim.job_id"},
		"no token":           {succeeded(with(func(c *queuev1.Claim) { c.Token = "" }), `1`), "outcome.claim.token"},
		"no queue":           {succeeded(with(func(c *queuev1.Claim) { c.Queue = "" }), `1`), "outcome.claim.queue"},
		"no queue at all":    {succeeded(with(func(c *queuev1.Claim) { c.Queue = "job" }), `1`), "outcome.claim.queue"},
		"nothing happened":   {&queuev1.Outcome{Claim: claim}, "outcome.result"},
		"a result, not JSON": {succeeded(claim, `{"sent":`), "outcome.success.result_json"},
		"a result, not UTF-8": {
			succeeded(claim, "\"\xff\""), "outcome.success.result_json",
		},
		"permanent, and again": {
			failed(claim, &queuev1.Failure{Message: "no", Permanent: true, RetryAfter: durationpb.New(time.Second)}), "outcome.failure.retry_after",
		},
		"again before now": {
			failed(claim, &queuev1.Failure{Message: "no", RetryAfter: durationpb.New(-time.Second)}), "outcome.failure.retry_after",
		},
		"again at no time": {
			failed(claim, &queuev1.Failure{Message: "no", RetryAfter: &durationpb.Duration{Seconds: 1, Nanos: -5}}), "outcome.failure.retry_after",
		},
	} {
		_, err := b.worker.FinishJob(as(within(t), "worker"), &queuev1.FinishJobRequest{Outcome: c.outcome})
		if status.Code(err) != codes.InvalidArgument {
			t.Errorf("with %s, FinishJob returned %v, want INVALID_ARGUMENT", name, err)
			continue
		}
		detail := wantStatus(t, err, codes.InvalidArgument, queuev1.ErrorReason_ERROR_REASON_INVALID_REQUEST)
		if detail.GetField() != c.field {
			t.Errorf("with %s, the status names the field %q, want %q", name, detail.GetField(), c.field)
		}
	}
	if now := b.remote.count(); now != asked {
		t.Errorf("requests that were refused made the server ask the store %d times", now-asked)
	}
	if stored := b.stored(claim.GetJobId()); stored.Status != exyron.StatusActive || stored.Attempt != 1 || stored.Result != nil || stored.Error != nil {
		t.Errorf("after requests that were refused the job is stored as %+v", stored)
	}
	if lost := b.renew(claim); len(lost) != 0 {
		t.Error("after requests that were refused the claim is lost")
	}
	if done := b.finish(succeeded(claim, `"sent"`)); done.GetState() != queuev1.OutcomeState_OUTCOME_STATE_STORED {
		t.Errorf("after requests that were refused FinishJob returned %v", done)
	}
}

// TestFinishWithFailure checks what becomes of a job whose run failed: the rules are those of a
// worker of the library.
func TestFinishWithFailure(t *testing.T) {
	b := startWorkers(t, nil)
	backoff := func(job *queuev1.NewJob) {
		job.Options.MaxAttempts = new(int32(3))
		job.Options.Backoff = &queuev1.Backoff{
			Kind: queuev1.BackoffKind_BACKOFF_KIND_LINEAR, Base: durationpb.New(40 * time.Millisecond), Jitter: new(false),
		}
	}
	// check compares the answer of FinishJob and the stored job with what is wanted. A negative
	// delay means that the job gets no other run.
	check := func(what string, done *queuev1.FinishJobResponse, id string, state exyron.Status, attempt int, delay time.Duration, text string) {
		t.Helper()
		if done.GetState() != queuev1.OutcomeState_OUTCOME_STATE_STORED || done.GetJobStatus() != statusOf(state) {
			t.Errorf("%s: FinishJob returned %v, want the outcome stored and the job %s", what, done, state)
		}
		if again := delay >= 0; again != (done.RetryDelay != nil) || (again && done.GetRetryDelay().AsDuration() != delay) {
			t.Errorf("%s: FinishJob returned the delay %v, want %v", what, done.RetryDelay, delay)
		}
		stored := b.stored(id)
		if stored.Status != state || stored.Attempt != attempt || stored.Error == nil || stored.Error.Message != text || stored.Error.Retryable != (delay >= 0) {
			t.Errorf("%s: the job is stored as %+v with the error %+v, want it %s at attempt %d with the error %q", what, stored, stored.Error, state, attempt, text)
		}
		if delay > 0 && !stored.RunAt.After(time.Now().Add(-time.Second)) {
			t.Errorf("%s: the job is to run at %v", what, stored.RunAt)
		}
	}

	t.Run("another run after the backoff, and the dead letters after the last one", func(t *testing.T) {
		got := b.run(backoff)
		id := got.GetJob().GetId()
		began := time.Now()
		check("the first run", b.finish(failed(got.GetClaim(), &queuev1.Failure{Message: "boom"})), id, exyron.StatusPending, 2, 40*time.Millisecond, "boom")
		early := b.ready(1)
		if len(early) == 1 && time.Since(began) < 40*time.Millisecond {
			t.Errorf("the job was handed out again %v after it failed, before its delay of 40ms had passed", time.Since(began))
		}
		if len(early) == 1 {
			got = early[0] // The machine was slow, and the delay has passed.
		} else {
			got = b.one() // The server moves the job to its queue when it is due.
		}
		if took := time.Since(began); took < 40*time.Millisecond {
			t.Errorf("the second run began %v after the first one failed, want 40ms or more", took)
		}
		if got.GetJob().GetId() != id || got.GetJob().GetAttempt() != 2 || got.GetJob().GetError().GetMessage() != "boom" {
			t.Fatalf("the second run is of %v", got.GetJob())
		}
		check("the second run", b.finish(failed(got.GetClaim(), &queuev1.Failure{Message: "boom again"})), id, exyron.StatusPending, 3, 80*time.Millisecond, "boom again")
		got = b.one()
		if got.GetJob().GetId() != id || got.GetJob().GetAttempt() != 3 {
			t.Fatalf("the third run is of %v", got.GetJob())
		}
		check("the last run", b.finish(failed(got.GetClaim(), &queuev1.Failure{Message: "the last"})), id, exyron.StatusDead, 3, -1, "the last")
		if more := b.ready(1); len(more) != 0 {
			t.Errorf("a job in the dead letters was handed out: %v", more)
		}
		read, err := b.client.GetJob(as(within(t), "reader"), &queuev1.GetJobRequest{JobId: id})
		if err != nil || read.GetJob().GetStatus() != queuev1.JobStatus_JOB_STATUS_DEAD || read.GetJob().GetError().GetMessage() != "the last" {
			t.Errorf("GetJob returned %v, %v", read, err)
		}
	})

	t.Run("no other run after a permanent failure", func(t *testing.T) {
		got := b.run(backoff)
		done := b.finish(failed(got.GetClaim(), &queuev1.Failure{Message: "no address", Permanent: true}))
		check("the first run", done, got.GetJob().GetId(), exyron.StatusDead, 1, -1, "no address")
	})

	t.Run("another run at the time that the worker names", func(t *testing.T) {
		// It is a request and not a failure, so the runs that are allowed do not limit it.
		got := b.run(backoff, func(job *queuev1.NewJob) { job.Options.MaxAttempts = new(int32(1)) })
		id := got.GetJob().GetId()
		began := time.Now()
		done := b.finish(failed(got.GetClaim(), &queuev1.Failure{Message: "busy", RetryAfter: durationpb.New(60 * time.Millisecond)}))
		check("the first run", done, id, exyron.StatusPending, 2, 60*time.Millisecond, "busy")
		got = b.one()
		if took := time.Since(began); took < 60*time.Millisecond {
			t.Errorf("the second run began %v after the first one, want 60ms or more", took)
		}
		if got.GetJob().GetId() != id || got.GetJob().GetAttempt() != 2 || got.GetJob().GetMaxAttempts() != 1 {
			t.Fatalf("the second run is of %v", got.GetJob())
		}
		// Without a message the job keeps the error that it had, and with no time it runs at once.
		done = b.finish(failed(got.GetClaim(), &queuev1.Failure{RetryAfter: durationpb.New(0)}))
		check("the second run", done, id, exyron.StatusPending, 3, 0, "busy")
		again := b.ready(1)
		if len(again) != 1 || again[0].GetJob().GetAttempt() != 3 {
			t.Fatalf("after a request to run again at once the worker got %v", again)
		}
		if done := b.finish(succeeded(again[0].GetClaim(), `true`)); done.GetJobStatus() != queuev1.JobStatus_JOB_STATUS_COMPLETED {
			t.Errorf("FinishJob returned %v", done)
		}
	})

	t.Run("a failure without a text", func(t *testing.T) {
		got := b.run(backoff)
		done := b.finish(failed(got.GetClaim(), &queuev1.Failure{Message: " \n"}))
		check("the first run", done, got.GetJob().GetId(), exyron.StatusPending, 2, 40*time.Millisecond, "Error")
	})
}

// TestFinishWithRelease checks a job that its worker gives back.
func TestFinishWithRelease(t *testing.T) {
	b := startWorkers(t, nil)
	first := b.run()
	id := first.GetJob().GetId()

	// A job that never started costs no attempt.
	done := b.finish(released(first.GetClaim(), false))
	if done.GetState() != queuev1.OutcomeState_OUTCOME_STATE_STORED || done.GetJobStatus() != queuev1.JobStatus_JOB_STATUS_PENDING || done.RetryDelay != nil {
		t.Errorf("FinishJob returned %v", done)
	}
	if stored := b.stored(id); stored.Status != exyron.StatusPending || stored.Attempt != 1 || !stored.StartedAt.IsZero() || stored.Error != nil {
		t.Errorf("the job that was given back is stored as %+v", stored)
	}
	second := b.ready(1)
	if len(second) != 1 || second[0].GetJob().GetId() != id || second[0].GetJob().GetAttempt() != 1 {
		t.Fatalf("after the job was given back the worker got %v", second)
	}
	if second[0].GetClaim().GetToken() == first.GetClaim().GetToken() {
		t.Error("the job was handed out again with the token that it had before")
	}

	// A run that had begun counts, as for a worker of the library that is stopped in a run.
	b.finish(released(second[0].GetClaim(), true))
	if stored := b.stored(id); stored.Status != exyron.StatusPending || stored.Attempt != 2 {
		t.Errorf("the job that was given back in the middle of a run is stored as %+v", stored)
	}
	third := b.ready(1)
	if len(third) != 1 || third[0].GetJob().GetAttempt() != 2 {
		t.Fatalf("after the job was given back in a run the worker got %v", third)
	}

	// A claim that has ended gives nothing back.
	if done := b.finish(released(first.GetClaim(), true)); done.GetState() != queuev1.OutcomeState_OUTCOME_STATE_CLAIM_LOST {
		t.Errorf("FinishJob for a claim that has ended returned %v", done)
	}
	if stored := b.stored(id); stored.Status != exyron.StatusActive || stored.Attempt != 2 {
		t.Errorf("after a claim that has ended gave the job back, it is stored as %+v", stored)
	}
}

// step is what happens in one run of a job, in a test that lets a worker of the library and a
// worker that reaches only the server do the same.
type step struct {
	fails     bool
	message   string
	permanent bool
	after     *time.Duration // run again after this time
}

// err is what a handler of a Go program returns for the step.
func (s step) err() error {
	cause := errors.New(s.message)
	switch {
	case !s.fails:
		return nil
	case s.after != nil && s.message == "":
		return exyron.RetryAfter(*s.after, nil)
	case s.after != nil:
		return exyron.RetryAfter(*s.after, cause)
	case s.permanent:
		return exyron.Permanent(cause)
	}
	return cause
}

// outcome is what a worker in another language reports for the step.
func (s step) outcome(claim *queuev1.Claim) *queuev1.Outcome {
	if !s.fails {
		return succeeded(claim, `"done"`)
	}
	failure := &queuev1.Failure{Message: s.message, Permanent: s.permanent}
	if s.after != nil {
		failure.RetryAfter = durationpb.New(*s.after)
	}
	return failed(claim, failure)
}

// TestSameRulesAsAWorkerOfTheLibrary runs the same jobs twice: with a worker of the library on
// one store, and through the server with a worker that only makes calls on another. What the
// stores are told after each run that failed has to be the same, field by field, and so do the
// jobs when they have ended.
func TestSameRulesAsAWorkerOfTheLibrary(t *testing.T) {
	boom := step{fails: true, message: "boom"}
	scripts := map[string][]step{
		"fails until it is dead":       {boom, boom, boom},
		"fails twice, then succeeds":   {boom, {fails: true, message: "boom again"}, {}},
		"succeeds at once":             {{}},
		"cannot be helped":             {{fails: true, message: "no address", permanent: true}},
		"asks for another run":         {{fails: true, message: "busy", after: new(30 * time.Millisecond)}, {}},
		"asks again past its last run": {boom, boom, {fails: true, message: "busy", after: new(time.Millisecond)}, boom},
		"asks without a reason":        {boom, {fails: true, after: new(20 * time.Millisecond)}, boom},
		"asks to run at once":          {{fails: true, message: "now", after: new(time.Duration(0))}, {}},
		"fails without a text":         {{fails: true, message: "  "}, {fails: true}, boom},
		"a delay that is no whole ms":  {{fails: true, message: "odd", after: new(1500 * time.Microsecond)}, {}},
	}
	kinds := map[string]exyron.Backoff{
		"fails until it is dead":     exyron.BackoffLinear,
		"fails twice, then succeeds": exyron.BackoffFixed,
	}

	// The side of the server. It is started first, so that it looks for what is left of the test
	// when the worker of the library has stopped.
	b := startWorkers(t, nil)

	// The side of the library.
	local := memstore.New()
	t.Cleanup(func() { _ = local.Close() })
	told := &watched{Storage: local}
	work(t, watchedWaiter{watched: told, waiter: local}, "mail", map[string]exyron.Handler{
		"send": func(_ context.Context, job *exyron.Job) (json.RawMessage, error) {
			var name string
			if err := json.Unmarshal(job.Payload, &name); err != nil {
				return nil, exyron.Permanent(err)
			}
			script := scripts[name]
			if job.Attempt > len(script) {
				return nil, exyron.Permanent(fmt.Errorf("the job %q has no run %d", name, job.Attempt))
			}
			if err := script[job.Attempt-1].err(); err != nil {
				return nil, err
			}
			return json.RawMessage(`"done"`), nil
		},
	})

	// The same jobs for both sides. The worker of the library gets all of them at once, since it
	// looks for jobs that are due only once a second.
	jobs := map[string]*exyron.Job{}
	for name := range scripts {
		payload, err := json.Marshal(name)
		if err != nil {
			t.Fatal(err)
		}
		job := exyron.NewJob("send", payload)
		job.Queue = "mail"
		job.MaxAttempts = 3
		job.BackoffBase = new(20 * time.Millisecond)
		job.BackoffCap = new(35 * time.Millisecond)
		job.BackoffJitter = new(false)
		if kind, ok := kinds[name]; ok {
			job.Backoff = kind
		}
		jobs[name] = job
		same := *job
		if err := local.Enqueue(t.Context(), &same); err != nil {
			t.Fatal(err)
		}
	}

	for name, script := range scripts {
		job := jobs[name]
		same := *job
		if err := b.store.Store.Enqueue(t.Context(), &same); err != nil {
			t.Fatal(err)
		}

		// The worker that only makes calls.
		for run := 1; ; run++ {
			got := b.one()
			if got.GetJob().GetId() != job.ID || got.GetJob().GetAttempt() != int64(run) || run > len(script) {
				t.Fatalf("%s: run %d is of %v", name, run, got.GetJob())
			}
			done := b.finish(script[run-1].outcome(got.GetClaim()))
			if done.GetState() != queuev1.OutcomeState_OUTCOME_STATE_STORED {
				t.Fatalf("%s: FinishJob for run %d returned %v", name, run, done)
			}
			if done.GetJobStatus() != queuev1.JobStatus_JOB_STATUS_PENDING {
				break
			}
		}
		var mine *exyron.Job
		waitFor(t, "the worker of the library has ended the job "+name, func() bool {
			var err error
			mine, err = local.Job(t.Context(), job.ID)
			return err == nil && (mine.Status == exyron.StatusCompleted || mine.Status == exyron.StatusDead)
		})
		theirs := b.stored(job.ID)

		// What the stores were told after each run that failed.
		library, server := told.failed(job.ID), b.remote.failed(job.ID)
		if len(library) != len(server) {
			t.Fatalf("%s: the store of the library was told of %d failures, and the one of the server of %d", name, len(library), len(server))
		}
		for i := range library {
			l, s := library[i], server[i]
			if l.Status != s.Status || l.Delay != s.Delay || (l.Err == nil) != (s.Err == nil) || (l.Err != nil && l.Err.Error() != s.Err.Error()) {
				t.Errorf("%s: after run %d the library told its store %+v, and the server told its store %+v", name, i+1, l, s)
			}
		}

		// The jobs as they are stored. The times at which things happened differ, and only those.
		for _, at := range []func(*exyron.Job) *time.Time{
			func(j *exyron.Job) *time.Time { return &j.RunAt },
			func(j *exyron.Job) *time.Time { return &j.StartedAt },
			func(j *exyron.Job) *time.Time { return &j.CompletedAt },
		} {
			if at(mine).IsZero() != at(theirs).IsZero() {
				t.Errorf("%s: one of the jobs has a time that the other has not: %+v and %+v", name, mine, theirs)
			}
			*at(mine), *at(theirs) = time.Time{}, time.Time{}
		}
		if !reflect.DeepEqual(mine, theirs) {
			t.Errorf("%s: the library left the job as\n%+v with the error %+v\nand the server as\n%+v with the error %+v", name, mine, mine.Error, theirs, theirs.Error)
		}
	}
}

// TestRenewJobs checks that claims are confirmed together, and which of them come back as lost.
func TestRenewJobs(t *testing.T) {
	b := startWorkers(t, nil)
	b.add(mail())
	b.add(mail())
	b.add(mail())
	got := b.ready(3)
	if len(got) != 3 {
		t.Fatalf("the worker got %d jobs, want three", len(got))
	}
	claims := []*queuev1.Claim{got[0].GetClaim(), got[1].GetClaim(), got[2].GetClaim()}

	if lost := b.renew(claims...); len(lost) != 0 {
		t.Errorf("of three claims that hold, %q are lost", lost)
	}
	if n := b.remote.count("Confirm"); n != 1 {
		t.Errorf("three claims were confirmed with %d calls of the store, want one", n)
	}
	if lost := b.renew(); len(lost) != 0 || b.remote.count("Confirm") != 1 {
		t.Errorf("a request without claims returned %q and asked the store", lost)
	}

	// A claim that has ended is lost, and the others are renewed all the same.
	b.finish(succeeded(claims[1], `1`))
	if lost := b.renew(claims...); !slices.Equal(lost, []string{claims[1].GetJobId()}) {
		t.Errorf("after one of three jobs ended, %q are lost, want that one", lost)
	}

	// Requests that are refused renew nothing.
	confirmed := b.remote.count("Confirm")
	for field, broken := range map[string]*queuev1.Claim{
		"claims[1].job_id": {Queue: "mail", Token: "t"},
		"claims[1].token":  {JobId: "a", Queue: "mail"},
		"claims[1].queue":  {JobId: "a", Token: "t"},
	} {
		_, err := b.worker.RenewJobs(as(within(t), "worker"), &queuev1.RenewJobsRequest{Claims: []*queuev1.Claim{claims[0], broken, claims[2]}})
		detail := wantStatus(t, err, codes.InvalidArgument, queuev1.ErrorReason_ERROR_REASON_INVALID_REQUEST)
		if detail.GetField() != field {
			t.Errorf("the status names the field %q, want %q", detail.GetField(), field)
		}
	}
	// One claim for a queue that the caller may not use: none is renewed.
	_, err := b.worker.RenewJobs(as(within(t), "worker"), &queuev1.RenewJobsRequest{Claims: []*queuev1.Claim{
		claims[0], {JobId: "a", Queue: "bills", Token: "t"},
	}})
	wantStatus(t, err, codes.PermissionDenied, queuev1.ErrorReason_ERROR_REASON_NOT_ALLOWED)
	if now := b.remote.count("Confirm"); now != confirmed {
		t.Errorf("requests that were refused made the server confirm claims %d times", now-confirmed)
	}
}

// TestClaimsOfOthers checks the claims that a caller does not have: with the token of another
// job, for a queue that is not the one of the job, for a job that does not exist. Each counts as
// lost, in RenewJobs and in FinishJob, and nothing is changed.
func TestClaimsOfOthers(t *testing.T) {
	b := startWorkers(t, nil)
	ctx := as(within(t), "all") // This caller may run the jobs of every queue.
	mailID := b.add(mail())
	billID := b.add(mail(func(job *queuev1.NewJob) { job.Options.Queue = "bills" }))
	var held []*queuev1.Claim
	for _, queue := range []string{"mail", "bills"} {
		response, err := b.worker.FetchJobs(ctx, &queuev1.FetchJobsRequest{Queue: queue, MaxJobs: 1})
		if err != nil || len(response.GetAssignments()) != 1 {
			t.Fatalf("FetchJobs for the queue %q returned %v, %v", queue, response, err)
		}
		held = append(held, response.GetAssignments()[0].GetClaim())
	}
	letter, bill := held[0], held[1]
	if letter.GetJobId() != mailID || bill.GetJobId() != billID {
		t.Fatalf("the claims are %v and %v", letter, bill)
	}

	for name, c := range map[string]struct {
		claim *queuev1.Claim
		asked bool // whether the store is asked to confirm it
	}{
		"the token of another job":         {&queuev1.Claim{JobId: mailID, Queue: "mail", Token: bill.GetToken()}, true},
		"a token that was made up":         {&queuev1.Claim{JobId: mailID, Queue: "mail", Token: "guess"}, true},
		"a queue that is not the job's":    {&queuev1.Claim{JobId: mailID, Queue: "bills", Token: letter.GetToken()}, false},
		"the queue of the token's job":     {&queuev1.Claim{JobId: mailID, Queue: "bills", Token: bill.GetToken()}, false},
		"a job that the store has not got": {&queuev1.Claim{JobId: "nothing", Queue: "mail", Token: letter.GetToken()}, false},
	} {
		confirmed, ended := b.remote.count("Confirm"), b.remote.count("Complete", "Fail", "Release")
		renewed, err := b.worker.RenewJobs(ctx, &queuev1.RenewJobsRequest{Claims: []*queuev1.Claim{c.claim}})
		if err != nil || !slices.Equal(renewed.GetLostJobIds(), []string{c.claim.GetJobId()}) {
			t.Errorf("with %s, RenewJobs returned %v, %v, want the claim lost", name, renewed, err)
		}
		if asked := b.remote.count("Confirm") != confirmed; asked != c.asked {
			t.Errorf("with %s, the store was asked to confirm the claim: %v, want %v", name, asked, c.asked)
		}
		for what, outcome := range map[string]*queuev1.Outcome{
			"a success":  succeeded(c.claim, `"taken"`),
			"a failure":  failed(c.claim, &queuev1.Failure{Message: "taken", Permanent: true}),
			"given back": released(c.claim, true),
		} {
			done, err := b.worker.FinishJob(ctx, &queuev1.FinishJobRequest{Outcome: outcome})
			if err != nil || done.GetState() != queuev1.OutcomeState_OUTCOME_STATE_CLAIM_LOST || done.GetJobStatus() != queuev1.JobStatus_JOB_STATUS_UNSPECIFIED {
				t.Errorf("with %s, FinishJob with %s returned %v, %v, want the claim lost", name, what, done, err)
			}
		}
		if !c.asked && b.remote.count("Complete", "Fail", "Release") != ended {
			t.Errorf("with %s, the store was asked to end the claim", name)
		}
	}
	for _, id := range []string{mailID, billID} {
		if stored := b.stored(id); stored.Status != exyron.StatusActive || stored.Attempt != 1 || stored.Result != nil || stored.Error != nil {
			t.Errorf("after claims that the caller did not have, the job %q is stored as %+v", id, stored)
		}
	}
	renewed, err := b.worker.RenewJobs(ctx, &queuev1.RenewJobsRequest{Claims: held})
	if err != nil || len(renewed.GetLostJobIds()) != 0 {
		t.Errorf("after claims that the caller did not have, RenewJobs for the real ones returned %v, %v", renewed, err)
	}

	// The server reads the job of each claim and does not count on the store, which can be one of
	// somebody else. The stores of this library know such claims too: the one in memory does not
	// renew a claim that names another queue than the one its job is in, nor one with the token
	// of another job.
	wrongQueue := exyron.Claim{Job: &exyron.Job{ID: mailID, Queue: "bills"}, Token: letter.GetToken()}
	if lost, err := b.store.Confirm(t.Context(), []exyron.Claim{wrongQueue}); err != nil || !slices.Equal(lost, []string{mailID}) {
		t.Errorf("the store in memory answered a claim that names another queue with %q, %v, want the claim lost", lost, err)
	}
	if back, err := b.store.Release(t.Context(), []exyron.Claim{wrongQueue}, true); err != nil || len(back) != 0 {
		t.Errorf("the store in memory gave back the job of a claim that names another queue: %q, %v", back, err)
	}
	wrongToken := exyron.Claim{Job: &exyron.Job{ID: mailID, Queue: "mail"}, Token: bill.GetToken()}
	if lost, err := b.store.Confirm(t.Context(), []exyron.Claim{wrongToken}); err != nil || !slices.Equal(lost, []string{mailID}) {
		t.Errorf("the store in memory answered a claim with the token of another job with %q, %v", lost, err)
	}
	if err := b.store.Complete(t.Context(), wrongToken, nil); !errors.Is(err, exyron.ErrClaimLost) {
		t.Errorf("the store in memory ended a claim with the token of another job: %v", err)
	}

	for _, claim := range held {
		done, err := b.worker.FinishJob(ctx, &queuev1.FinishJobRequest{Outcome: succeeded(claim, `"mine"`)})
		if err != nil || done.GetState() != queuev1.OutcomeState_OUTCOME_STATE_STORED {
			t.Errorf("FinishJob for a real claim returned %v, %v", done, err)
		}
	}
}

// TestServerMovesDelayedJobs checks that a job that is added for later reaches a worker that
// only makes calls. No other program works on the store, so the server moved it to its queue.
func TestServerMovesDelayedJobs(t *testing.T) {
	b := startWorkers(t, nil)
	began := time.Now()
	id := b.add(mail(func(job *queuev1.NewJob) {
		job.Options.Start = &queuev1.EnqueueOptions_Delay{Delay: durationpb.New(200 * time.Millisecond)}
	}))
	if stored := b.stored(id); stored.Status != exyron.StatusScheduled {
		t.Fatalf("a job that was added for later is %s", stored.Status)
	}
	if early := b.ready(1); len(early) == 1 {
		if took := time.Since(began); took < 200*time.Millisecond {
			t.Fatalf("the job was handed out %v after it was added, before its delay of 200ms had passed", took)
		}
		b.finish(released(early[0].GetClaim(), false)) // The machine was slow, and the delay has passed.
	}
	got := b.one()
	if took := time.Since(began); took < 200*time.Millisecond {
		t.Errorf("the job was handed out %v after it was added with a delay of 200ms", took)
	}
	if got.GetJob().GetId() != id || got.GetJob().GetAttempt() != 1 {
		t.Errorf("the worker got %v", got.GetJob())
	}
	if b.seen.count() != 0 {
		t.Errorf("the server reported %d errors", b.seen.count())
	}
}

// TestJobOfAWorkerThatIsGone checks that a job whose worker does not renew its claim is handed
// out again, and that renewing keeps a job. The times of the storage format are shortened, so
// that the test does not wait a minute.
func TestJobOfAWorkerThatIsGone(t *testing.T) {
	const lostAfter = time.Second
	b := setup{workers: true, tune: func(k *keeper) { k.recoverEvery, k.recoverAfter = 20*time.Millisecond, lostAfter }}.start(t)
	first := b.run()
	id := first.GetJob().GetId()

	// The worker is gone: it renews nothing. Another one gets the job.
	began := time.Now()
	second := b.one()
	if took := time.Since(began); took < lostAfter-100*time.Millisecond {
		t.Errorf("the job was handed out again after %v, want only after %v without a renewal", took, lostAfter)
	}
	if second.GetJob().GetId() != id || second.GetClaim().GetToken() == first.GetClaim().GetToken() {
		t.Fatalf("the second worker got %v with %v", second.GetJob(), second.GetClaim())
	}
	// The first run was cut off and not counted, as for a worker of the library that is gone.
	if second.GetJob().GetAttempt() != 1 {
		t.Errorf("the job was handed out again as attempt %d", second.GetJob().GetAttempt())
	}

	// The first worker comes back. Its claim is lost, in both methods, and it cannot end the job.
	if lost := b.renew(first.GetClaim()); !slices.Equal(lost, []string{id}) {
		t.Errorf("the worker that was gone renewed its claim and was told that %q are lost", lost)
	}
	if done := b.finish(succeeded(first.GetClaim(), `"late"`)); done.GetState() != queuev1.OutcomeState_OUTCOME_STATE_CLAIM_LOST {
		t.Errorf("the worker that was gone reported its run and was told %v", done)
	}
	if stored := b.stored(id); stored.Status != exyron.StatusActive || stored.Result != nil {
		t.Errorf("after the worker that was gone reported its run, the job is stored as %+v", stored)
	}

	// The second worker renews in time, for longer than a claim holds without it, and keeps the job.
	for until := time.Now().Add(lostAfter + 500*time.Millisecond); time.Now().Before(until); time.Sleep(100 * time.Millisecond) {
		if lost := b.renew(second.GetClaim()); len(lost) != 0 {
			t.Fatalf("a claim that is renewed every 100ms is lost after %v", time.Since(began))
		}
	}
	if more := b.ready(1); len(more) != 0 {
		t.Error("a job whose claim is renewed was handed out again")
	}
	if done := b.finish(succeeded(second.GetClaim(), `"sent"`)); done.GetState() != queuev1.OutcomeState_OUTCOME_STATE_STORED {
		t.Errorf("the worker that renewed its claim reported its run and was told %v", done)
	}
	if b.seen.count() != 0 {
		t.Errorf("the server reported %d errors", b.seen.count())
	}
}

// TestWorkerLimits checks the limits of the calls of workers.
func TestWorkerLimits(t *testing.T) {
	t.Run("the calls that wait for jobs", func(t *testing.T) {
		b := startWorkers(t, func(config *Config) { config.MaxWaitingFetches, config.MaxWaitingCalls = 2, 1 })
		base, leave := context.WithCancel(within(t))
		defer leave()
		ctx := as(base, "worker")
		long := &queuev1.FetchJobsRequest{Queue: "mail", MaxJobs: 1, Wait: durationpb.New(20 * time.Second)}
		first, second := b.fetchLater(ctx, 1), b.fetchLater(ctx, 1)
		waitFor(t, "two workers wait", func() bool { return b.server.fetching.count() == 2 && b.remote.count("ClaimWait") == 2 })

		// No third one may wait, and it claims nothing.
		asked := b.remote.count("Claim", "ClaimWait")
		_, err := b.worker.FetchJobs(ctx, long)
		wantStatus(t, err, codes.ResourceExhausted, queuev1.ErrorReason_ERROR_REASON_TOO_MANY_WAITING)
		if now := b.remote.count("Claim", "ClaimWait"); now != asked {
			t.Errorf("a call that could not wait made the server ask the store for jobs %d times", now-asked)
		}
		// A call that does not wait is not held up.
		if response, err := b.worker.FetchJobs(ctx, &queuev1.FetchJobsRequest{Queue: "mail", MaxJobs: 1}); err != nil || len(response.GetAssignments()) != 0 {
			t.Errorf("FetchJobs without a time to wait returned %v, %v while no more calls could wait", response, err)
		}

		// The limit is not the one of the callers that wait for results: one of those may still
		// wait, and a second one not, while the workers wait.
		id := b.add(mail(func(job *queuev1.NewJob) {
			job.Options.Start = &queuev1.EnqueueOptions_Delay{Delay: durationpb.New(time.Hour)}
		}))
		awaited := make(chan error, 1)
		go func() {
			_, err := b.client.AwaitJob(as(base, "reader"), &queuev1.AwaitJobRequest{JobId: id})
			awaited <- err
		}()
		waitFor(t, "a caller waits for a result", func() bool { return b.server.waiting.count() == 1 })
		_, err = b.client.AwaitJob(as(within(t), "reader"), &queuev1.AwaitJobRequest{JobId: id})
		wantStatus(t, err, codes.ResourceExhausted, queuev1.ErrorReason_ERROR_REASON_TOO_MANY_WAITING)
		if b.server.fetching.count() != 2 {
			t.Errorf("%d workers wait, want two", b.server.fetching.count())
		}

		leave()
		for _, answer := range []<-chan fetched{first, second} {
			if got := <-answer; status.Code(got.err) != codes.Canceled || len(got.jobs) != 0 {
				t.Errorf("the call of a worker that left ended with %v, %v", got.jobs, got.err)
			}
		}
		if code := status.Code(<-awaited); code != codes.Canceled {
			t.Errorf("the call of a caller that left ended with %v", code)
		}
		waitFor(t, "no call waits", func() bool { return b.server.fetching.count() == 0 && b.server.waiting.count() == 0 })
	})

	t.Run("the claims of one renewal", func(t *testing.T) {
		b := startWorkers(t, func(config *Config) { config.MaxRenewClaims = 2 })
		b.add(mail())
		b.add(mail())
		b.add(mail())
		got := b.ready(3)
		if len(got) != 3 {
			t.Fatalf("the worker got %d jobs, want three", len(got))
		}
		asked := b.remote.count()
		_, err := b.worker.RenewJobs(as(within(t), "worker"), &queuev1.RenewJobsRequest{
			Claims: []*queuev1.Claim{got[0].GetClaim(), got[1].GetClaim(), got[2].GetClaim()},
		})
		wantStatus(t, err, codes.ResourceExhausted, queuev1.ErrorReason_ERROR_REASON_BATCH_TOO_LARGE)
		if now := b.remote.count(); now != asked {
			t.Errorf("a renewal with too many claims made the server ask the store %d times", now-asked)
		}
		if lost := b.renew(got[0].GetClaim(), got[1].GetClaim()); len(lost) != 0 {
			t.Errorf("a renewal at the limit lost %q", lost)
		}
	})

	t.Run("the queues that the server looks after", func(t *testing.T) {
		b := setup{
			workers: true,
			change:  func(config *Config) { config.MaxWorkerQueues = 1 },
			tune:    func(k *keeper) { k.recoverEvery = 20 * time.Millisecond },
		}.start(t)
		ctx := as(within(t), "all") // This caller may run the jobs of every queue.
		bills := func(job *queuev1.NewJob) { job.Options.Queue = "bills" }
		fetch := func(queue string) (*queuev1.FetchJobsResponse, error) {
			return b.worker.FetchJobs(ctx, &queuev1.FetchJobsRequest{Queue: queue, MaxJobs: 1})
		}
		b.add(mail())
		billID := b.add(mail(bills))
		letter, err := fetch("mail")
		if err != nil || len(letter.GetAssignments()) != 1 {
			t.Fatalf("FetchJobs for the first queue returned %v, %v", letter, err)
		}

		// The server looks after one queue now, which is all it may. A call for one more queue is
		// refused, with a time to wait or without, and claims nothing.
		asked := b.remote.count("Claim", "ClaimWait")
		for _, wait := range []*durationpb.Duration{nil, durationpb.New(5 * time.Second)} {
			_, err := b.worker.FetchJobs(ctx, &queuev1.FetchJobsRequest{Queue: "bills", MaxJobs: 1, Wait: wait})
			wantStatus(t, err, codes.ResourceExhausted, queuev1.ErrorReason_ERROR_REASON_TOO_MANY_QUEUES)
		}
		if now := b.remote.count("Claim", "ClaimWait"); now != asked {
			t.Errorf("a call for a queue that the server cannot look after made it ask the store for jobs %d times", now-asked)
		}
		if stored := b.stored(billID); stored.Status != exyron.StatusPending {
			t.Errorf("after the refused calls the job of the other queue is %s", stored.Status)
		}

		// The queue that the server looks after goes on as before.
		b.add(mail())
		if more, err := fetch("mail"); err != nil || len(more.GetAssignments()) != 1 {
			t.Errorf("at the limit, FetchJobs for the queue that the server looks after returned %v, %v", more, err)
		}

		// A job of the other queue that was handed out elsewhere, as by another server of the same
		// store: its claim is renewed and ended here all the same, and the server does not begin
		// to look after its queue.
		elsewhere, err := b.store.Claim(t.Context(), "bills", 1)
		if err != nil || len(elsewhere) != 1 || elsewhere[0].Job.ID != billID {
			t.Fatalf("the job of the other queue is claimed as %v, %v", elsewhere, err)
		}
		bill := &queuev1.Claim{JobId: billID, Queue: "bills", Token: elsewhere[0].Token}
		renewed, err := b.worker.RenewJobs(ctx, &queuev1.RenewJobsRequest{
			Claims: []*queuev1.Claim{bill, letter.GetAssignments()[0].GetClaim()},
		})
		if err != nil || len(renewed.GetLostJobIds()) != 0 {
			t.Errorf("at the limit, RenewJobs returned %v, %v, want both claims renewed", renewed, err)
		}
		done, err := b.worker.FinishJob(ctx, &queuev1.FinishJobRequest{Outcome: succeeded(bill, `"paid"`)})
		if err != nil || done.GetState() != queuev1.OutcomeState_OUTCOME_STATE_STORED {
			t.Errorf("at the limit, FinishJob returned %v, %v, want the outcome stored", done, err)
		}
		if stored := b.stored(billID); stored.Status != exyron.StatusCompleted {
			t.Errorf("after FinishJob the job of the other queue is %s", stored.Status)
		}
		k := b.server.keeper
		if n := k.count(); n != 1 {
			t.Errorf("after claims on jobs of one more queue the server looks after %d queues, want the one", n)
		}
		if _, err := fetch("bills"); err == nil {
			t.Error("after claims on jobs of one more queue, FetchJobs for that queue is no longer refused")
		}

		// There is room again once the server has forgotten the queue, which takes five minutes
		// without a call for it. The test shortens that only now, so that the queue was not
		// forgotten on the way here. The keeper reads the time under this lock.
		second := b.add(mail(bills))
		k.mu.Lock()
		k.forgetAfter = 150 * time.Millisecond
		k.mu.Unlock()
		var got *queuev1.FetchJobsResponse
		waitFor(t, "the server has room for another queue", func() bool {
			var err error
			if got, err = fetch("bills"); err != nil {
				wantStatus(t, err, codes.ResourceExhausted, queuev1.ErrorReason_ERROR_REASON_TOO_MANY_QUEUES)
				return false
			}
			return true
		})
		if jobs := got.GetAssignments(); len(jobs) != 1 || jobs[0].GetJob().GetId() != second {
			t.Errorf("once there was room, FetchJobs for the other queue returned %v, want the job %q", got, second)
		}
		if b.seen.count() != 0 {
			t.Errorf("the server reported %d errors", b.seen.count())
		}
	})
}

// TestStopWhileWorkersWait checks the stop of a server with workers: those that wait for jobs are
// told to ask elsewhere and have claimed nothing, the claims that workers hold are not touched,
// and another server of the same store takes them.
func TestStopWhileWorkersWait(t *testing.T) {
	for name, wrap := range map[string]func(*faulty) exyron.Storage{
		"a store that tells when a job arrives": nil,
		"a store that has to be asked":          func(store *faulty) exyron.Storage { return polled{store} },
	} {
		t.Run(name, func(t *testing.T) {
			b := setup{workers: true, wrap: wrap}.start(t)
			running := b.run()
			before := b.stored(running.GetJob().GetId())

			ctx := as(within(t), "worker")
			answers := []<-chan fetched{b.fetchLater(ctx, 1), b.fetchLater(ctx, 1), b.fetchLater(ctx, 1)}
			waitFor(t, "three workers wait", func() bool { return b.server.fetching.count() == 3 })

			if err := b.stop(); err != nil {
				t.Errorf("Run returned %v after a stop in which no call had to be cut off", err)
			}
			for _, answer := range answers {
				got := <-answer
				wantStatus(t, got.err, codes.Unavailable, queuev1.ErrorReason_ERROR_REASON_SERVER_STOPPING)
				if len(got.jobs) != 0 {
					t.Errorf("a worker that was told to ask elsewhere got %v", got.jobs)
				}
			}
			if b.server.fetching.count() != 0 {
				t.Errorf("%d calls still count as waiting", b.server.fetching.count())
			}
			select {
			case <-b.server.waits.done():
			default:
				t.Error("the server still works on the store after Run has returned")
			}

			// The claim of the worker that runs a job is as it was.
			if after := b.stored(running.GetJob().GetId()); !reflect.DeepEqual(before, after) {
				t.Errorf("the job that a worker runs was %+v and is %+v after the stop", before, after)
			}
			// The worker goes on at another server of the same store.
			other := setup{workers: true, wrap: wrap, store: b.store}.start(t)
			if lost := other.renew(running.GetClaim()); len(lost) != 0 {
				t.Error("at another server the claim is lost")
			}
			if done := other.finish(succeeded(running.GetClaim(), `"sent"`)); done.GetState() != queuev1.OutcomeState_OUTCOME_STATE_STORED {
				t.Errorf("at another server FinishJob returned %v", done)
			}
		})
	}
}

// TestJobsClaimedForNobody checks the jobs that a store hands out just when the call that asked
// for them ends. Each is sent to its worker, or given back to its queue.
func TestJobsClaimedForNobody(t *testing.T) {
	late := func(w *watched) { w.late = true }
	prompt := func(w *watched) { w.late = false }
	long := &queuev1.FetchJobsRequest{Queue: "mail", MaxJobs: 1, Wait: durationpb.New(20 * time.Second)}

	t.Run("the server stops, and the worker is still there", func(t *testing.T) {
		b := startWorkers(t, nil)
		b.remote.set(late)
		id := b.add(mail())
		answer := b.fetchLater(as(within(t), "worker"), 1)
		waitFor(t, "the worker waits", func() bool { return b.server.fetching.count() == 1 })
		if err := b.stop(); err != nil {
			t.Errorf("Run returned %v", err)
		}
		got := <-answer
		if got.err != nil || len(got.jobs) != 1 || got.jobs[0].GetJob().GetId() != id {
			t.Fatalf("the worker got %v, %v, want the job that was claimed for it while the server stopped", got.jobs, got.err)
		}
		if stored := b.stored(id); stored.Status != exyron.StatusActive || b.remote.count("Release") != 0 {
			t.Errorf("the job that was sent to its worker is stored as %+v, and %d jobs were given back", stored, b.remote.count("Release"))
		}
	})

	t.Run("the worker has left", func(t *testing.T) {
		b := startWorkers(t, nil)
		b.remote.set(late)
		id := b.add(mail())
		brief, cancel := context.WithTimeout(as(within(t), "worker"), 200*time.Millisecond)
		defer cancel()
		_, err := b.worker.FetchJobs(brief, long)
		if status.Code(err) != codes.DeadlineExceeded {
			t.Fatalf("FetchJobs returned %v, want DEADLINE_EXCEEDED", err)
		}
		waitFor(t, "the job is given back", func() bool { return b.remote.count("Release") == 1 })
		waitFor(t, "the call has ended", func() bool { return b.server.fetching.count() == 0 })
		if stored := b.stored(id); stored.Status != exyron.StatusPending || stored.Attempt != 1 {
			t.Errorf("the job that was claimed for a worker that left is stored as %+v", stored)
		}
		// The next worker gets it, and no run was counted.
		b.remote.set(prompt)
		if next := b.ready(1); len(next) != 1 || next[0].GetJob().GetId() != id || next[0].GetJob().GetAttempt() != 1 {
			t.Errorf("the next worker got %v", next)
		}
		if b.seen.count() != 0 {
			t.Errorf("the server reported %d errors", b.seen.count())
		}
	})

	t.Run("the worker has left, and the store does not take the job back", func(t *testing.T) {
		b := setup{workers: true, tune: func(k *keeper) { k.recoverEvery, k.recoverAfter = 20*time.Millisecond, 500*time.Millisecond }}.start(t)
		b.remote.set(late)
		down := errors.New("connection reset")
		b.remote.fail("Release", down)
		id := b.add(mail())
		brief, cancel := context.WithTimeout(as(within(t), "worker"), 200*time.Millisecond)
		defer cancel()
		_, err := b.worker.FetchJobs(brief, long)
		if status.Code(err) != codes.DeadlineExceeded {
			t.Fatalf("FetchJobs returned %v, want DEADLINE_EXCEEDED", err)
		}
		// The program is told, and the job stays claimed until it is put back like the job of a
		// worker that is gone. That is also what becomes of a job whose response got lost.
		waitFor(t, "the error is reported", func() bool { return b.seen.has(down) })
		b.remote.set(prompt)
		next := b.one()
		if next.GetJob().GetId() != id || next.GetJob().GetAttempt() != 1 {
			t.Errorf("the next worker got %v", next.GetJob())
		}
	})
}

// TestFetchEndsWithTheCaller is the line "the caller stopped waiting" of the table of statuses
// for the calls of workers. Most callers get this status from their own library, so the methods
// are called without a server here.
func TestFetchEndsWithTheCaller(t *testing.T) {
	leaks(t)
	store := memstore.New()
	defer func() { _ = store.Close() }()
	w := &workers{
		store: store, waiter: store, keeper: newKeeper(store, func(context.Context, error) {}, DefaultMaxWorkerQueues),
		fetching: newCalls(0), waits: &pending{}, maxJobs: 10, maxWait: time.Minute, maxRenew: 10,
	}
	signed := withIdentity(t.Context(), Identity{AllQueues: true, CanWork: true})
	long := &queuev1.FetchJobsRequest{Queue: "mail", MaxJobs: 1, Wait: durationpb.New(time.Minute)}

	brief, cancel := context.WithTimeout(signed, 50*time.Millisecond)
	defer cancel()
	_, err := w.FetchJobs(brief, long)
	wantStatus(t, err, codes.DeadlineExceeded, queuev1.ErrorReason_ERROR_REASON_WAIT_ENDED)

	gone, leave := context.WithCancel(signed)
	result := make(chan error, 1)
	go func() {
		_, err := w.FetchJobs(gone, long)
		result <- err
	}()
	waitFor(t, "the call waits", func() bool { return w.fetching.count() == 1 })
	leave()
	wantStatus(t, <-result, codes.Canceled, queuev1.ErrorReason_ERROR_REASON_WAIT_ENDED)
	if w.fetching.count() != 0 {
		t.Errorf("%d calls still count as waiting", w.fetching.count())
	}

	// A caller that is gone before the store is asked.
	_, err = w.FetchJobs(gone, &queuev1.FetchJobsRequest{Queue: "mail", MaxJobs: 1})
	wantStatus(t, err, codes.Canceled, queuev1.ErrorReason_ERROR_REASON_WAIT_ENDED)
	claim := &queuev1.Claim{JobId: "a", Queue: "mail", Token: "t"}
	_, err = w.RenewJobs(gone, &queuev1.RenewJobsRequest{Claims: []*queuev1.Claim{claim}})
	detail := wantStatus(t, err, codes.Canceled, queuev1.ErrorReason_ERROR_REASON_WAIT_ENDED)
	if !slices.Equal(detail.GetJobIds(), []string{"a"}) {
		t.Errorf("the status of RenewJobs has the ids %q", detail.GetJobIds())
	}
	_, err = w.FinishJob(gone, &queuev1.FinishJobRequest{Outcome: succeeded(claim, `1`)})
	detail = wantStatus(t, err, codes.Canceled, queuev1.ErrorReason_ERROR_REASON_WAIT_ENDED)
	if !slices.Equal(detail.GetJobIds(), []string{"a"}) {
		t.Errorf("the status of FinishJob has the ids %q", detail.GetJobIds())
	}
	select {
	case <-w.waits.done():
	default:
		t.Error("calls that have ended still count as working on the store")
	}
}

// TestWorkersNotServed is the line "the server is not set up for workers" of the table of
// statuses: a server without a store for workers says so, to every caller that it knows.
func TestWorkersNotServed(t *testing.T) {
	b := start(t, nil)
	claim := &queuev1.Claim{JobId: "a", Queue: "mail", Token: "t"}
	for name, call := range map[string]func(context.Context) error{
		"FetchJobs": func(ctx context.Context) error {
			_, err := b.worker.FetchJobs(ctx, &queuev1.FetchJobsRequest{Queue: "mail", MaxJobs: 1})
			return err
		},
		"RenewJobs": func(ctx context.Context) error {
			_, err := b.worker.RenewJobs(ctx, &queuev1.RenewJobsRequest{Claims: []*queuev1.Claim{claim}})
			return err
		},
		"FinishJob": func(ctx context.Context) error {
			_, err := b.worker.FinishJob(ctx, &queuev1.FinishJobRequest{Outcome: succeeded(claim, `1`)})
			return err
		},
	} {
		// A caller that the server does not know learns nothing about what it serves.
		wantStatus(t, call(within(t)), codes.Unauthenticated, queuev1.ErrorReason_ERROR_REASON_NOT_SIGNED_IN)
		for _, token := range []string{"worker", "all", "writer", "nobody"} {
			err := call(as(within(t), token))
			if status.Code(err) != codes.Unimplemented {
				t.Errorf("%s as the caller %q returned %v, want UNIMPLEMENTED", name, token, err)
				continue
			}
			wantStatus(t, err, codes.Unimplemented, queuev1.ErrorReason_ERROR_REASON_WORKERS_NOT_SERVED)
		}
	}
	if b.server.keeper != nil || b.server.fetching.count() != 0 {
		t.Error("a server without a store for workers does regular work for one")
	}
}

// TestWorkerStoreUnavailable is the line "the store cannot be reached" of the table of statuses
// for the calls of workers. It also checks what a worker finds after an answer that got lost.
func TestWorkerStoreUnavailable(t *testing.T) {
	b := startWorkers(t, nil)
	ctx := as(within(t), "worker")
	got := b.run()
	claim, id := got.GetClaim(), got.GetJob().GetId()
	down := errors.New("dial tcp 10.1.2.3:6379: connection refused")
	check := func(method string, err error, ids ...string) {
		t.Helper()
		detail := wantStatus(t, err, codes.Unavailable, queuev1.ErrorReason_ERROR_REASON_STORE_UNAVAILABLE)
		if !slices.Equal(detail.GetJobIds(), ids) {
			t.Errorf("%s: the status has the ids %q, want %q", method, detail.GetJobIds(), ids)
		}
		if text := err.Error(); strings.Contains(text, "10.1.2.3") || strings.Contains(text, "refused") {
			t.Errorf("%s: the status tells the caller about the store: %s", method, text)
		}
	}

	b.remote.fail("", down)
	_, err := b.worker.FetchJobs(ctx, &queuev1.FetchJobsRequest{Queue: "mail", MaxJobs: 1})
	check("FetchJobs", err)
	_, err = b.worker.FetchJobs(ctx, &queuev1.FetchJobsRequest{Queue: "mail", MaxJobs: 1, Wait: durationpb.New(5 * time.Second)})
	check("FetchJobs with a time to wait", err)
	_, err = b.worker.RenewJobs(ctx, &queuev1.RenewJobsRequest{Claims: []*queuev1.Claim{claim}})
	check("RenewJobs", err, id)
	_, err = b.worker.FinishJob(ctx, &queuev1.FinishJobRequest{Outcome: succeeded(claim, `"sent"`)})
	check("FinishJob", err, id)
	if !b.seen.has(down) || b.seen.count() != 4 {
		t.Errorf("%d errors were reported, want the one of the store 4 times", b.seen.count())
	}

	// The store reads the job, and then fails each call that would renew or end the claim.
	b.remote.fail("", nil)
	for _, method := range []string{"Confirm", "Complete", "Fail", "Release"} {
		b.remote.fail(method, down)
	}
	_, err = b.worker.RenewJobs(ctx, &queuev1.RenewJobsRequest{Claims: []*queuev1.Claim{claim}})
	check("RenewJobs", err, id)
	for what, outcome := range map[string]*queuev1.Outcome{
		"a success":  succeeded(claim, `"sent"`),
		"a failure":  failed(claim, &queuev1.Failure{Message: "boom"}),
		"given back": released(claim, true),
	} {
		_, err = b.worker.FinishJob(ctx, &queuev1.FinishJobRequest{Outcome: outcome})
		check("FinishJob with "+what, err, id)
	}
	// Nothing was stored, so the claim holds, and the same call works when the store is back.
	for _, method := range []string{"Confirm", "Complete", "Fail", "Release"} {
		b.remote.fail(method, nil)
	}
	if stored := b.stored(id); stored.Status != exyron.StatusActive || stored.Attempt != 1 {
		t.Errorf("after calls that the store did not take, the job is stored as %+v", stored)
	}
	if lost := b.renew(claim); len(lost) != 0 {
		t.Error("after calls that the store did not take, the claim is lost")
	}

	// An answer that gets lost: the store has the outcome, and the worker is not told. It says
	// the same again, and learns that its claim has ended. Reading the job tells it how.
	b.remote.set(func(w *watched) { w.lost = down })
	_, err = b.worker.FinishJob(ctx, &queuev1.FinishJobRequest{Outcome: succeeded(claim, `"sent"`)})
	check("FinishJob whose answer got lost", err, id)
	b.remote.set(func(w *watched) { w.lost = nil })
	if done := b.finish(succeeded(claim, `"sent"`)); done.GetState() != queuev1.OutcomeState_OUTCOME_STATE_CLAIM_LOST {
		t.Errorf("FinishJob after an answer that got lost returned %v", done)
	}
	read, err := b.client.GetJob(as(within(t), "worker"), &queuev1.GetJobRequest{JobId: id})
	if err != nil || read.GetJob().GetStatus() != queuev1.JobStatus_JOB_STATUS_COMPLETED || string(read.GetJob().GetResultJson()) != `"sent"` {
		t.Errorf("GetJob after an answer that got lost returned %v, %v", read, err)
	}

	// A store that is closed.
	if err := b.store.Close(); err != nil {
		t.Fatal(err)
	}
	_, err = b.worker.FetchJobs(ctx, &queuev1.FetchJobsRequest{Queue: "mail", MaxJobs: 1, Wait: durationpb.New(5 * time.Second)})
	check("FetchJobs on a closed store", err)
	if !b.seen.has(exyron.ErrStoreClosed) {
		t.Error("the error of the closed store was not reported")
	}
}

// TestWorkerFormatMismatch is the line "another version of the format" of the table of statuses
// for the calls of workers.
func TestWorkerFormatMismatch(t *testing.T) {
	b := startWorkers(t, nil)
	ctx := as(within(t), "worker")
	claim := b.run().GetClaim()
	b.remote.fail("", fmt.Errorf("the store has version 2: %w", exyron.ErrFormatMismatch))

	_, err := b.worker.FetchJobs(ctx, &queuev1.FetchJobsRequest{Queue: "mail", MaxJobs: 1})
	wantStatus(t, err, codes.FailedPrecondition, queuev1.ErrorReason_ERROR_REASON_FORMAT_MISMATCH)
	_, err = b.worker.FetchJobs(ctx, &queuev1.FetchJobsRequest{Queue: "mail", MaxJobs: 1, Wait: durationpb.New(5 * time.Second)})
	wantStatus(t, err, codes.FailedPrecondition, queuev1.ErrorReason_ERROR_REASON_FORMAT_MISMATCH)
	_, err = b.worker.RenewJobs(ctx, &queuev1.RenewJobsRequest{Claims: []*queuev1.Claim{claim}})
	wantStatus(t, err, codes.FailedPrecondition, queuev1.ErrorReason_ERROR_REASON_FORMAT_MISMATCH)
	_, err = b.worker.FinishJob(ctx, &queuev1.FinishJobRequest{Outcome: succeeded(claim, `1`)})
	wantStatus(t, err, codes.FailedPrecondition, queuev1.ErrorReason_ERROR_REASON_FORMAT_MISMATCH)
	if !b.seen.has(exyron.ErrFormatMismatch) || b.seen.count() != 4 {
		t.Errorf("%d errors were reported, want the one of the store 4 times", b.seen.count())
	}
}
