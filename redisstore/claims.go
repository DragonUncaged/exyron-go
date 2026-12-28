package redisstore

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/redis/rueidis"

	exyron "github.com/DragonUncaged/exyron-go"
	"github.com/DragonUncaged/exyron-go/internal/fault"
	"github.com/DragonUncaged/exyron-go/internal/format"
	"github.com/DragonUncaged/exyron-go/internal/millis"
)

// What ackJob, nackJob and ackAndClaim answer. With any other answer they have changed nothing.
const (
	applied = 1
	// appliedBefore means that the job already shows the effect of this very call.
	appliedBefore = 2
)

// timeText returns the present time as the storage format has it.
func timeText() string { return time.Now().UTC().Format("2006-01-02T15:04:05.000Z") }

// Claim implements [exyron.Claimer].
func (s *Store) Claim(ctx context.Context, queue string, limit int) ([]exyron.Claim, error) {
	if err := exyron.CheckQueue(queue); err != nil {
		return nil, err
	}
	if err := s.usable(ctx); err != nil || limit < 1 {
		return nil, err
	}
	keys := []string{s.ready(queue), s.active(queue), s.jobPrefix(), s.priority(queue), s.paused()}
	args := []string{strconv.Itoa(limit), timeText(), queue}
	// A second try would claim other jobs, and those of the first one would be unknown to all.
	reply, err := s.ask(ctx, s.run(ctx, s.scripts.claimJobs, keys, args)).AsStrSlice()
	if err != nil {
		return nil, fmt.Errorf("redisstore: claim: %w", err)
	}
	return s.take(ctx, reply)
}

// take reads the reply of a script that claims.
func (s *Store) take(ctx context.Context, reply []string) ([]exyron.Claim, error) {
	decoded, err := format.DecodeClaims(reply)
	if err != nil {
		return nil, fmt.Errorf("redisstore: claim: %w", err)
	}
	claims := make([]exyron.Claim, 0, len(decoded))
	for _, claim := range decoded {
		if claim.Err != nil {
			s.bury(ctx, claim)
			continue
		}
		claims = append(claims, exyron.Claim{Job: claim.Job, Token: claim.Token})
	}
	if err := s.usable(context.WithoutCancel(ctx)); err != nil {
		// The version changed, or the store was closed, while the call was under way. If the jobs
		// cannot be handed back, they are recovered later.
		_, _ = s.release(ctx, claims, false)
		return nil, err
	}
	return claims, nil
}

// bury sends a claimed job that cannot be read to the dead letters. If that fails, the job stays
// active until it is recovered, and the next claim tries again.
func (s *Store) bury(ctx context.Context, claim format.Claim) {
	reason := claim.Err.Error()
	if broken, ok := errors.AsType[*format.RecordError](claim.Err); ok {
		reason = broken.Reason // the text that the Node version stores
	}
	_, _ = s.nack(ctx, claim.ID, claim.Token, "dead", &exyron.JobError{Message: reason}, 0)
}

// Complete implements [exyron.Claimer].
func (s *Store) Complete(ctx context.Context, claim exyron.Claim, result json.RawMessage) error {
	id := claim.Job.ID
	if err := exyron.CheckResult(result); err != nil {
		return fmt.Errorf("job %q: %w", id, err)
	}
	if err := s.open(ctx); err != nil {
		return err
	}
	held, err := s.endClaim(ctx, s.scripts.ackJob, id, []string{claim.Token, timeText(), id, string(result)})
	if err != nil {
		return fmt.Errorf("redisstore: complete job %q: %w", id, err)
	}
	if !held {
		return fault.New(exyron.ErrClaimLost, "%q", id)
	}
	return nil
}

// CompleteAndClaim implements [exyron.CompleteClaimer].
func (s *Store) CompleteAndClaim(ctx context.Context, claim exyron.Claim, result json.RawMessage, queue string) (*exyron.Claim, error) {
	if err := exyron.CheckQueue(queue); err != nil {
		return nil, err
	}
	if s.usable(ctx) != nil { // It may still complete, or knows the reason why not.
		return nil, s.Complete(ctx, claim, result)
	}
	id := claim.Job.ID
	if err := exyron.CheckResult(result); err != nil {
		return nil, fmt.Errorf("job %q: %w", id, err)
	}
	keys := []string{s.jobKey(id), s.prefix, s.ready(queue), s.active(queue), s.jobPrefix(), s.priority(queue), s.paused()}
	args := []string{claim.Token, timeText(), id, string(result), queue}
	reply := s.ask(ctx, s.run(ctx, s.scripts.ackAndClaim, keys, args))
	answer, next, err := readAckAndClaim(reply)
	if err != nil {
		answer, err = s.completeAfter(ctx, reply, err, keys[:2], args[:4])
	}
	if err != nil {
		return nil, fmt.Errorf("redisstore: complete job %q: %w", id, err)
	}
	if answer != applied {
		return nil, fault.New(exyron.ErrClaimLost, "%q", id)
	}
	if len(next) == 0 {
		return nil, nil
	}
	// The job is completed, so whatever keeps the next one from the caller is no error of this call.
	claims, _ := s.take(ctx, next)
	if len(claims) == 0 {
		return nil, nil
	}
	return &claims[0], nil
}

// readAckAndClaim returns the answer about the completion, and the next job as take needs it.
func readAckAndClaim(reply rueidis.RedisResult) (answer int64, next []string, err error) {
	parts, err := reply.ToArray()
	if err != nil {
		return 0, nil, err
	}
	if len(parts) == 0 {
		return 0, nil, errors.New("the script returned nothing")
	}
	if answer, err = parts[0].ToInt64(); err != nil {
		return 0, nil, err
	}
	for _, part := range parts[1:] {
		text, err := part.ToString()
		if err != nil {
			return 0, nil, err
		}
		next = append(next, text)
	}
	return answer, next, nil
}

// completeAfter runs ackJob after ackAndClaim has failed with cause, and returns applied if the job
// is completed. Running ackAndClaim again could claim a second job. If Redis refused it, the reason
// can be the next job, which must not keep this one from being completed.
func (s *Store) completeAfter(ctx context.Context, failed rueidis.RedisResult, cause error, keys, args []string) (int64, error) {
	unanswered := hasNoAnswer(failed)
	if _, refused := rueidis.IsRedisErr(failed.Error()); !refused && !unanswered {
		return 0, cause
	}
	answer, err := s.ask(ctx, s.run(ctx, s.scripts.ackJob, keys, args)).ToInt64()
	if err != nil || answer != appliedBefore {
		return answer, err
	}
	if unanswered {
		return applied, nil // ackAndClaim did it. The job it may have claimed is recovered later.
	}
	return 0, cause // It is open which call completed the job. The record tells.
}

// Fail implements [exyron.Claimer].
func (s *Store) Fail(ctx context.Context, claim exyron.Claim, failure exyron.Failure) error {
	id := claim.Job.ID
	mode := ""
	switch failure.Status {
	case exyron.StatusPending:
		mode = "requeue"
	case exyron.StatusDead:
		mode = "dead"
	case exyron.StatusFailed:
		mode = "fail"
	case exyron.StatusScheduled, exyron.StatusActive, exyron.StatusCompleted:
	}
	if mode == "" {
		return fmt.Errorf("job %q cannot become %q after a run that failed", id, failure.Status)
	}
	var reason *exyron.JobError
	if failure.Err != nil {
		reason = &exyron.JobError{Message: failure.Err.Error(), Retryable: failure.Status == exyron.StatusPending}
	}
	if err := s.open(ctx); err != nil {
		return err
	}
	held, err := s.nack(ctx, id, claim.Token, mode, reason, failure.Delay)
	if err != nil {
		return fmt.Errorf("redisstore: fail job %q: %w", id, err)
	}
	if !held {
		return fault.New(exyron.ErrClaimLost, "%q", id)
	}
	return nil
}

// nack ends a claim without a completion, and reports whether the caller had it.
func (s *Store) nack(ctx context.Context, id, token, mode string, reason *exyron.JobError, delay time.Duration) (bool, error) {
	text := ""
	if reason != nil {
		data, err := json.Marshal(reason) // This also replaces what is not UTF-8.
		if err != nil {
			return false, err
		}
		text = string(data)
	}
	wait := int64(0)
	if delay > 0 {
		wait = millis.Whole(delay) + 1 // The script cuts the present time to milliseconds.
	}
	const statuses = "" // The token says which job is meant.
	return s.endClaim(ctx, s.scripts.nackJob, id,
		[]string{id, mode, text, strconv.FormatInt(wait, 10), rand.Text(), statuses, token})
}

// endClaim runs ackJob or nackJob, and reports whether the caller had the job. If there is no
// answer, it tries once more with the same arguments. Only then can
// appliedBefore be about this call. Otherwise it is about an earlier one.
func (s *Store) endClaim(ctx context.Context, script script, id string, args []string) (bool, error) {
	call := s.run(ctx, script, []string{s.jobKey(id), s.prefix}, args)
	reply := s.ask(ctx, call)
	resent := hasNoAnswer(reply)
	if resent {
		reply = s.ask(ctx, call)
	}
	answer, err := reply.ToInt64()
	return answer == applied || (resent && answer == appliedBefore), err
}

// Release implements [exyron.Claimer].
func (s *Store) Release(ctx context.Context, claims []exyron.Claim, countAttempt bool) ([]string, error) {
	if err := s.open(ctx); err != nil {
		return nil, err
	}
	return s.release(ctx, claims, countAttempt)
}

// release is like Release, and also works while the store is being closed.
func (s *Store) release(ctx context.Context, claims []exyron.Claim, countAttempt bool) ([]string, error) {
	count := "0"
	if countAttempt {
		count = "1"
	}
	var released []string
	for queue, held := range byQueue(claims) {
		keys := []string{s.active(queue), s.priority(queue), s.jobPrefix(), s.seq(queue)}
		// A second try would leave out the jobs that the first one has put back.
		ids, err := s.ask(ctx, s.run(ctx, s.scripts.returnHeldJobs, keys, append([]string{count}, held...))).AsStrSlice()
		if err != nil {
			return released, fmt.Errorf("redisstore: release: %w", err)
		}
		released = append(released, ids...)
	}
	return released, nil
}

// Confirm implements [exyron.Keeper].
func (s *Store) Confirm(ctx context.Context, claims []exyron.Claim) ([]string, error) {
	if err := s.open(ctx); err != nil {
		return nil, err
	}
	var lost []string
	for queue, held := range byQueue(claims) {
		ids, err := s.askAgain(ctx, s.run(ctx, s.scripts.confirmJobs, []string{s.active(queue), s.jobPrefix()}, held)).AsStrSlice()
		if err != nil {
			return lost, fmt.Errorf("redisstore: confirm: %w", err)
		}
		lost = append(lost, ids...)
	}
	return lost, nil
}

// byQueue returns the id and the token of each claim, one after the other, for each queue.
func byQueue(claims []exyron.Claim) map[string][]string {
	queues := map[string][]string{}
	for _, claim := range claims {
		queues[claim.Job.Queue] = append(queues[claim.Job.Queue], claim.Job.ID, claim.Token)
	}
	return queues
}

// Recover implements [exyron.Keeper].
func (s *Store) Recover(ctx context.Context, queue string, unconfirmedFor time.Duration) ([]string, error) {
	if err := exyron.CheckQueue(queue); err != nil {
		return nil, err
	}
	if err := s.usable(ctx); err != nil {
		return nil, err
	}
	keys := []string{s.active(queue), s.jobPrefix(), s.priority(queue), s.processing(queue), s.seq(queue)}
	args := []string{strconv.FormatInt(millis.Whole(unconfirmedFor), 10)}
	// A second try would leave out the jobs that the first one has put back.
	recovered, err := s.ask(ctx, s.run(ctx, s.scripts.recoverJobs, keys, args)).AsStrSlice()
	if err != nil {
		return nil, fmt.Errorf("redisstore: recover: %w", err)
	}
	return recovered, nil
}

// Promote implements [exyron.Keeper].
func (s *Store) Promote(ctx context.Context, limit int) (int, time.Time, error) {
	if err := s.usable(ctx); err != nil {
		return 0, time.Time{}, err
	}
	promoted := 0
	if limit > 0 { // The script takes a negative limit for none.
		keys := []string{s.scheduled(), s.jobPrefix(), s.prefix}
		// A second try would not count the jobs that the first one has moved.
		ids, err := s.ask(ctx, s.run(ctx, s.scripts.promoteJobs, keys, []string{strconv.Itoa(limit)})).ToArray()
		if err != nil {
			return 0, time.Time{}, fmt.Errorf("redisstore: promote: %w", err)
		}
		promoted = len(ids)
	}
	first, err := s.askAgain(ctx, func() rueidis.RedisResult {
		return s.client.Do(ctx, s.client.B().Zrange().Key(s.scheduled()).Min("0").Max("0").Withscores().Build())
	}).AsZScores()
	if err != nil {
		return promoted, time.Time{}, fmt.Errorf("redisstore: promote: read the next time: %w", err)
	}
	if len(first) == 0 {
		return promoted, time.Time{}, nil
	}
	return promoted, time.UnixMilli(int64(first[0].Score)).UTC(), nil
}

// Job implements [exyron.Reader].
func (s *Store) Job(ctx context.Context, id string) (*exyron.Job, error) {
	if err := s.open(ctx); err != nil {
		return nil, err
	}
	hash, err := s.askAgain(ctx, func() rueidis.RedisResult {
		return s.client.Do(ctx, s.client.B().Hgetall().Key(s.jobKey(id)).Build())
	}).AsStrMap()
	if err != nil {
		return nil, fmt.Errorf("redisstore: read job %q: %w", id, err)
	}
	if len(hash) == 0 {
		return nil, fault.New(exyron.ErrJobNotFound, "%q", id)
	}
	return format.Decode(hash), nil
}
