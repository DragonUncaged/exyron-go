package rpcredis

import (
	"context"
	"slices"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/durationpb"

	exyron "github.com/DragonUncaged/exyron-go"
	"github.com/DragonUncaged/exyron-go/redisstore"
	"github.com/DragonUncaged/exyron-go/rpc/queuev1"
)

// A worker that waits for a job gets the one that a caller adds with Call, renews its claim, and
// says that the run succeeded. The caller, which has waited all the time, gets the result.
func TestWorkerRunsACall(t *testing.T) {
	s := newScene(t)

	// The worker asks while the queue is empty, and waits.
	type fetched struct {
		jobs []*queuev1.Assignment
		err  error
	}
	asWorker := s.as("worker")
	waiting := make(chan fetched, 1)
	go func() {
		response, err := s.worker.FetchJobs(asWorker, &queuev1.FetchJobsRequest{
			Queue: s.mail, MaxJobs: 1, Wait: durationpb.New(20 * time.Second),
		})
		waiting <- fetched{response.GetAssignments(), err}
	}()
	select {
	case early := <-waiting:
		t.Fatalf("FetchJobs for a queue without jobs returned %v, %v at once, though it may wait for 20 seconds", early.jobs, early.err)
	case <-time.After(500 * time.Millisecond):
	}

	// A caller adds a job and waits for its result.
	type answer struct {
		response *queuev1.CallResponse
		err      error
	}
	asCaller := s.as("caller")
	called := make(chan answer, 1)
	go func() {
		response, err := s.client.Call(asCaller, &queuev1.CallRequest{Job: &queuev1.NewJob{
			Name:        "greet",
			PayloadJson: []byte(`"Ada"`),
			Options:     &queuev1.EnqueueOptions{Queue: s.mail},
		}})
		called <- answer{response, err}
	}()

	var got *queuev1.Assignment
	select {
	case came := <-waiting:
		if came.err != nil || len(came.jobs) != 1 {
			t.Fatalf("the worker that waited got %v, %v, want the job that was added", came.jobs, came.err)
		}
		got = came.jobs[0]
	case <-time.After(15 * time.Second):
		t.Fatal("the worker that waited got no job within 15 seconds after one was added")
	}
	job, claim := got.GetJob(), got.GetClaim()
	if job.GetName() != "greet" || job.GetQueue() != s.mail || string(job.GetPayloadJson()) != `"Ada"` ||
		job.GetStatus() != queuev1.JobStatus_JOB_STATUS_ACTIVE || job.GetAttempt() != 1 {
		t.Errorf("the job of the assignment is %v", job)
	}
	if claim.GetJobId() != job.GetId() || claim.GetQueue() != s.mail || claim.GetToken() == "" {
		t.Errorf("the claim of the assignment is %v, for the job %q", claim, job.GetId())
	}
	if every, after := got.GetRenewEvery().AsDuration(), got.GetLostAfter().AsDuration(); every != 20*time.Second || after != 60*time.Second {
		t.Errorf("the worker is told to renew every %v, and that the claim is lost after %v", every, after)
	}
	if stored := s.read(job.GetId()); stored.GetStatus() != queuev1.JobStatus_JOB_STATUS_ACTIVE || stored.GetAttempt() != 1 {
		t.Errorf("while the worker has the job, the server returns it as %v", stored)
	}

	// The worker has its claim, in Redis too: it is renewed, and no job is lost.
	renewed, err := s.worker.RenewJobs(asWorker, &queuev1.RenewJobsRequest{Claims: []*queuev1.Claim{claim}})
	if err != nil || len(renewed.GetLostJobIds()) != 0 {
		t.Errorf("RenewJobs for the claim that the worker has returned %v, %v, want no job lost", renewed, err)
	}
	if !s.inSet(s.mail+":active", job.GetId()) {
		t.Error("Redis does not have the job among those that run")
	}

	// The caller still waits. It is answered when the worker has said that the run succeeded.
	select {
	case early := <-called:
		t.Fatalf("Call returned %v, %v before the job had run", early.response, early.err)
	case <-time.After(200 * time.Millisecond):
	}
	done, err := s.worker.FinishJob(asWorker, &queuev1.FinishJobRequest{Outcome: succeeded(claim, `"Hello, Ada"`)})
	if err != nil || done.GetState() != queuev1.OutcomeState_OUTCOME_STATE_STORED ||
		done.GetJobStatus() != queuev1.JobStatus_JOB_STATUS_COMPLETED || done.RetryDelay != nil {
		t.Fatalf("FinishJob returned %v, %v, want the success stored", done, err)
	}
	select {
	case result := <-called:
		if result.err != nil || string(result.response.GetResultJson()) != `"Hello, Ada"` || result.response.GetJobId() != job.GetId() {
			t.Errorf("Call returned %v, %v, want the result of the worker for the job %q", result.response, result.err, job.GetId())
		}
	case <-time.After(15 * time.Second):
		t.Fatal("Call did not return within 15 seconds after the worker had said that the run succeeded")
	}
	if stored := s.read(job.GetId()); stored.GetStatus() != queuev1.JobStatus_JOB_STATUS_COMPLETED ||
		string(stored.GetResultJson()) != `"Hello, Ada"` || stored.GetAttempt() != 1 {
		t.Errorf("after the run the server returns the job as %v", stored)
	}

	// The claim ended with its outcome. It cannot be renewed, and a second outcome changes nothing.
	if lost := s.renew(claim); !slices.Equal(lost, []string{job.GetId()}) {
		t.Errorf("RenewJobs for a claim that has ended says that %q are lost, want its job", lost)
	}
	if again := s.finish(failed(claim, &queuev1.Failure{Message: "too late"})); again.GetState() != queuev1.OutcomeState_OUTCOME_STATE_CLAIM_LOST {
		t.Errorf("FinishJob for a claim that has ended returned %v", again)
	}
	if stored := s.read(job.GetId()); stored.GetStatus() != queuev1.JobStatus_JOB_STATUS_COMPLETED || stored.GetError() != nil {
		t.Errorf("after a second outcome the server returns the job as %v", stored)
	}
	if more := s.ready(s.mail); len(more) != 0 {
		t.Errorf("after the run %d jobs are handed out", len(more))
	}
	s.quiet()
}

// A run that failed gets another one after the time that the worker asked for, once the server
// has moved the job back to its queue. A failure that no other run can help sends the job to the
// dead letters.
func TestFailures(t *testing.T) {
	const delay = 300 * time.Millisecond
	s := newScene(t)
	id := s.add(s.mail)
	first := s.one(s.mail)
	if first.GetJob().GetId() != id || first.GetJob().GetAttempt() != 1 {
		t.Fatalf("the worker got %v, want the first run of the job %q", first.GetJob(), id)
	}

	began := time.Now()
	done := s.finish(failed(first.GetClaim(), &queuev1.Failure{Message: "busy", RetryAfter: durationpb.New(delay)}))
	if done.GetState() != queuev1.OutcomeState_OUTCOME_STATE_STORED || done.GetJobStatus() != queuev1.JobStatus_JOB_STATUS_PENDING ||
		done.RetryDelay == nil || done.GetRetryDelay().AsDuration() != delay {
		t.Errorf("FinishJob returned %v, want another run after %v", done, delay)
	}
	if stored := s.read(id); stored.GetStatus() != queuev1.JobStatus_JOB_STATUS_PENDING || stored.GetAttempt() != 2 ||
		stored.GetError().GetMessage() != "busy" || !stored.GetError().GetRetryable() {
		t.Errorf("after the failure the server returns the job as %v", stored)
	}
	// Nothing here waits for a job: a call without a time to wait only takes what is in the
	// queue. So it is the regular work of the server that moves the job there when it is due.
	var second *queuev1.Assignment
	waitFor(t, "the server moves the job that failed back to its queue", func() bool {
		ready := s.ready(s.mail)
		if len(ready) == 1 {
			second = ready[0]
		}
		return len(ready) == 1
	})
	// The clock of Redis decides when the job is due, so the time here has some room.
	if took := time.Since(began); took < delay-50*time.Millisecond {
		t.Errorf("the second run began %v after the first one failed, want %v or more", took, delay)
	}
	if second.GetJob().GetId() != id || second.GetJob().GetAttempt() != 2 || second.GetJob().GetError().GetMessage() != "busy" ||
		second.GetClaim().GetToken() == first.GetClaim().GetToken() {
		t.Fatalf("the second run is of %v, with %v", second.GetJob(), second.GetClaim())
	}
	if lost := s.renew(first.GetClaim(), second.GetClaim()); !slices.Equal(lost, []string{id}) {
		t.Errorf("RenewJobs for the claim of the first run and that of the second says that %q are lost, want the job once", lost)
	}

	done = s.finish(failed(second.GetClaim(), &queuev1.Failure{Message: "broken", Permanent: true}))
	if done.GetState() != queuev1.OutcomeState_OUTCOME_STATE_STORED || done.GetJobStatus() != queuev1.JobStatus_JOB_STATUS_DEAD || done.RetryDelay != nil {
		t.Errorf("FinishJob with a permanent failure returned %v, want the job dead", done)
	}
	if stored := s.read(id); stored.GetStatus() != queuev1.JobStatus_JOB_STATUS_DEAD || stored.GetAttempt() != 2 ||
		stored.GetError().GetMessage() != "broken" || stored.GetError().GetRetryable() {
		t.Errorf("after the permanent failure the server returns the job as %v", stored)
	}
	if !s.inSet(s.mail+":dead", id) {
		t.Error("Redis does not have the job among the dead letters of its queue")
	}
	if s.inSet(s.mail+":active", id) {
		t.Error("Redis still has the dead job among those that run")
	}
	time.Sleep(delay) // A job that came back by mistake would be due by now.
	if more := s.ready(s.mail); len(more) != 0 {
		t.Errorf("after the permanent failure the job was handed out again: %v", more)
	}
	s.quiet()
}

// A job that a worker gives back can be fetched again: at once, and without an attempt counted
// if its run had not begun.
func TestJobGivenBack(t *testing.T) {
	s := newScene(t)
	id := s.add(s.mail)
	first := s.one(s.mail)

	done := s.finish(released(first.GetClaim(), false))
	if done.GetState() != queuev1.OutcomeState_OUTCOME_STATE_STORED || done.GetJobStatus() != queuev1.JobStatus_JOB_STATUS_PENDING || done.RetryDelay != nil {
		t.Errorf("FinishJob for a job that is given back returned %v", done)
	}
	if stored := s.read(id); stored.GetStatus() != queuev1.JobStatus_JOB_STATUS_PENDING || stored.GetAttempt() != 1 || stored.GetError() != nil {
		t.Errorf("the job that was given back is returned as %v", stored)
	}
	second := s.one(s.mail)
	if second.GetJob().GetId() != id || second.GetJob().GetAttempt() != 1 || second.GetClaim().GetToken() == first.GetClaim().GetToken() {
		t.Fatalf("after the job was given back the worker got %v with %v", second.GetJob(), second.GetClaim())
	}

	// A run that had begun counts.
	if done := s.finish(released(second.GetClaim(), true)); done.GetState() != queuev1.OutcomeState_OUTCOME_STATE_STORED {
		t.Errorf("FinishJob for a job that is given back in a run returned %v", done)
	}
	third := s.one(s.mail)
	if third.GetJob().GetId() != id || third.GetJob().GetAttempt() != 2 {
		t.Fatalf("after the job was given back in a run the worker got %v", third.GetJob())
	}

	// The claims that have ended give nothing back, and the one that holds is not touched by them.
	for _, old := range []*queuev1.Claim{first.GetClaim(), second.GetClaim()} {
		if done := s.finish(released(old, true)); done.GetState() != queuev1.OutcomeState_OUTCOME_STATE_CLAIM_LOST {
			t.Errorf("FinishJob for a claim that has ended returned %v", done)
		}
	}
	if stored := s.read(id); stored.GetStatus() != queuev1.JobStatus_JOB_STATUS_ACTIVE || stored.GetAttempt() != 2 {
		t.Errorf("after claims that have ended gave the job back, it is returned as %v", stored)
	}
	if done := s.finish(succeeded(third.GetClaim(), `"sent"`)); done.GetState() != queuev1.OutcomeState_OUTCOME_STATE_STORED {
		t.Errorf("FinishJob for the claim that holds returned %v", done)
	}
	s.quiet()
}

// A caller cannot renew or end a job with a claim that it does not have, in a store in Redis
// either: one that names another queue than that of its job, one with the token of another job
// or with a made-up one, and one for a job that does not exist. Each is lost in RenewJobs and in
// FinishJob, and the jobs stay as they were.
func TestClaimsOfOthers(t *testing.T) {
	s := newScene(t)
	mailID, billID := s.add(s.mail), s.add(s.bills)
	letter, bill := s.one(s.mail).GetClaim(), s.one(s.bills).GetClaim()
	if letter.GetJobId() != mailID || bill.GetJobId() != billID {
		t.Fatalf("the claims are %v and %v", letter, bill)
	}
	held := []*queuev1.Claim{letter, bill}

	for name, claim := range map[string]*queuev1.Claim{
		"the token of another job":         {JobId: mailID, Queue: s.mail, Token: bill.GetToken()},
		"a token that was made up":         {JobId: mailID, Queue: s.mail, Token: "guess"},
		"a queue that is not the job's":    {JobId: mailID, Queue: s.bills, Token: letter.GetToken()},
		"the queue of the token's job":     {JobId: mailID, Queue: s.bills, Token: bill.GetToken()},
		"a job that the store has not got": {JobId: "nothing", Queue: s.mail, Token: letter.GetToken()},
	} {
		// Alone, and among the claims that the caller has.
		if lost := s.renew(claim); !slices.Equal(lost, []string{claim.GetJobId()}) {
			t.Errorf("with %s, RenewJobs says that %q are lost, want the job of the claim", name, lost)
		}
		if lost := s.renew(letter, claim, bill); !slices.Equal(lost, []string{claim.GetJobId()}) {
			t.Errorf("with %s among the claims that the caller has, RenewJobs says that %q are lost, want only its job", name, lost)
		}
		for what, outcome := range map[string]*queuev1.Outcome{
			"a success":             succeeded(claim, `"taken"`),
			"a failure":             failed(claim, &queuev1.Failure{Message: "taken", Permanent: true}),
			"another run":           failed(claim, &queuev1.Failure{Message: "taken"}),
			"given back":            released(claim, false),
			"given back in its run": released(claim, true),
		} {
			done := s.finish(outcome)
			if done.GetState() != queuev1.OutcomeState_OUTCOME_STATE_CLAIM_LOST || done.GetJobStatus() != queuev1.JobStatus_JOB_STATUS_UNSPECIFIED {
				t.Errorf("with %s, FinishJob with %s returned %v, want the claim lost", name, what, done)
			}
		}
	}

	// The jobs are as they were, here and in Redis, and no other worker gets one of them.
	for _, id := range []string{mailID, billID} {
		stored, err := s.store.Job(t.Context(), id)
		if err != nil || stored.Status != exyron.StatusActive || stored.Attempt != 1 || stored.Result != nil || stored.Error != nil {
			t.Errorf("after claims that the caller did not have, the job %q is stored as %+v, %v", id, stored, err)
		}
	}
	if !s.inSet(s.mail+":active", mailID) || !s.inSet(s.bills+":active", billID) {
		t.Error("after claims that the caller did not have, Redis does not have both jobs among those that run in their queues")
	}
	if s.inSet(s.bills+":active", mailID) || s.inSet(s.bills+":dead", mailID) || s.inSet(s.mail+":dead", mailID) {
		t.Error("after claims that the caller did not have, the job is in a set where it does not belong")
	}
	for _, queue := range []string{s.mail, s.bills} {
		if more := s.ready(queue); len(more) != 0 {
			t.Errorf("after claims that the caller did not have, a job was handed out again: %v", more)
		}
	}
	if lost := s.renew(held...); len(lost) != 0 {
		t.Errorf("after claims that the caller did not have, RenewJobs for the real ones says that %q are lost", lost)
	}
	for _, claim := range held {
		if done := s.finish(succeeded(claim, `"sent"`)); done.GetState() != queuev1.OutcomeState_OUTCOME_STATE_STORED {
			t.Errorf("after claims that the caller did not have, FinishJob for the real claim on %q returned %v", claim.GetJobId(), done)
		}
	}
	s.quiet()
}

// impatient is the store with a shorter time after which a claim that was not renewed is lost.
// The server passes that time to the store with each call that puts jobs back, and it is a
// minute. A test cannot wait that long, so this store passes on its own time. All else is the
// store in Redis as it is.
type impatient struct {
	*redisstore.Store

	lostAfter time.Duration
}

func (i impatient) Recover(ctx context.Context, queue string, _ time.Duration) ([]string, error) {
	return i.Store.Recover(ctx, queue, i.lostAfter)
}

// The job of a worker that stops renewing is put back by the server and goes to another worker.
// The job of a worker that renews stays with it.
//
// A server puts back the jobs of a queue when it learns of the queue, and then every 30 seconds.
// So the test asks a second server of the same store, which learns of the queue only when the
// claim of the worker that is gone is old enough.
func TestJobOfAWorkerThatIsGone(t *testing.T) {
	const lostAfter = 2 * time.Second
	s := newScene(t)
	later := queuev1.NewWorkerServiceClient(s.serve(impatient{Store: s.store, lostAfter: lostAfter}))

	goneID, keptID := s.add(s.mail), s.add(s.mail)
	gone, kept := s.one(s.mail), s.one(s.mail)
	if gone.GetJob().GetId() != goneID || kept.GetJob().GetId() != keptID {
		t.Fatalf("the workers got the jobs %q and %q, want %q and %q", gone.GetJob().GetId(), kept.GetJob().GetId(), goneID, keptID)
	}

	// One worker renews its claim for longer than a claim holds without that. The other is gone.
	began := time.Now()
	for until := began.Add(lostAfter + 300*time.Millisecond); time.Now().Before(until); time.Sleep(100 * time.Millisecond) {
		if lost := s.renew(kept.GetClaim()); len(lost) != 0 {
			t.Fatalf("a claim that is renewed every 100ms is lost after %v", time.Since(began))
		}
	}
	if lost := s.renew(kept.GetClaim()); len(lost) != 0 {
		t.Fatalf("a claim that is renewed every 100ms is lost after %v", time.Since(began))
	}

	// Another worker asks the second server, and gets the job of the worker that is gone and no
	// other. The run that was cut off is not counted.
	second := s.fetch(later, s.mail, 2, 10*time.Second)
	if len(second) != 1 || second[0].GetJob().GetId() != goneID || second[0].GetJob().GetAttempt() != 1 ||
		second[0].GetClaim().GetToken() == gone.GetClaim().GetToken() {
		t.Fatalf("the worker that asked the second server got %v, want the job %q of the worker that is gone, in its first attempt", second, goneID)
	}
	if more := s.fetch(later, s.mail, 2, 0); len(more) != 0 {
		t.Errorf("a job whose claim is renewed was handed out again: %v", more)
	}
	if lost := s.renew(kept.GetClaim()); len(lost) != 0 {
		t.Errorf("the claim that was renewed is lost after the server put jobs back: %q", lost)
	}

	// The first worker comes back. Its claim is lost, in both methods, and it cannot end the job.
	if lost := s.renew(gone.GetClaim()); !slices.Equal(lost, []string{goneID}) {
		t.Errorf("the worker that was gone renewed its claim and was told that %q are lost", lost)
	}
	if done := s.finish(succeeded(gone.GetClaim(), `"late"`)); done.GetState() != queuev1.OutcomeState_OUTCOME_STATE_CLAIM_LOST {
		t.Errorf("the worker that was gone reported its run and was told %v", done)
	}
	if stored := s.read(goneID); stored.GetStatus() != queuev1.JobStatus_JOB_STATUS_ACTIVE || stored.ResultJson != nil {
		t.Errorf("after the worker that was gone reported its run, the server returns the job as %v", stored)
	}

	// The two workers that have the jobs end them, each at the server that it asked.
	done, err := later.FinishJob(s.as("all"), &queuev1.FinishJobRequest{Outcome: succeeded(second[0].GetClaim(), `"sent"`)})
	if err != nil || done.GetState() != queuev1.OutcomeState_OUTCOME_STATE_STORED {
		t.Errorf("the worker that got the job of the one that is gone reported its run and was told %v, %v", done, err)
	}
	if done := s.finish(succeeded(kept.GetClaim(), `"sent"`)); done.GetState() != queuev1.OutcomeState_OUTCOME_STATE_STORED {
		t.Errorf("the worker that renewed its claim reported its run and was told %v", done)
	}
	for _, id := range []string{goneID, keptID} {
		if stored := s.read(id); stored.GetStatus() != queuev1.JobStatus_JOB_STATUS_COMPLETED || string(stored.GetResultJson()) != `"sent"` || stored.GetAttempt() != 1 {
			t.Errorf("after both runs the server returns the job %q as %v", id, stored)
		}
	}
	s.quiet()
}
