package storagetest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	exyron "github.com/DragonUncaged/exyron-go"
	"github.com/DragonUncaged/exyron-go/memstore"
)

// A suite that finds nothing proves nothing. Each store here breaks one promise, and the
// check of that promise has to fail.

// recorder is a testing.TB that keeps what a check reports instead of failing.
type recorder struct {
	testing.TB
	ctx context.Context

	mu       sync.Mutex
	failures []string
	skipped  string
	cleanups []func()
}

func (r *recorder) Helper()                  {}
func (r *recorder) Context() context.Context { return r.ctx }
func (r *recorder) FailNow()                 { runtime.Goexit() }

func (r *recorder) Errorf(format string, args ...any) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.failures = append(r.failures, fmt.Sprintf(format, args...))
}

func (r *recorder) Skip(args ...any) {
	r.skipped = fmt.Sprint(args...)
	runtime.Goexit()
}

func (r *recorder) Cleanup(f func()) { r.cleanups = append(r.cleanups, f) }

// run checks one promise and returns what was reported. It has little patience, since a broken
// store may never do what the check waits for.
func run(t *testing.T, p promise, store exyron.Storage) *recorder {
	t.Helper()
	r := &recorder{TB: t, ctx: t.Context()}
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer func() {
			for _, f := range slices.Backward(r.cleanups) {
				f()
			}
		}()
		p.check(r, store, time.Second)
	}()
	<-done
	return r
}

// broken is a memstore in which some methods can be replaced.
type broken struct {
	*memstore.Store
	enqueue   func(context.Context, ...*exyron.Job) error
	claim     func(context.Context, string, int) ([]exyron.Claim, error)
	complete  func(context.Context, exyron.Claim, json.RawMessage) error
	fail      func(context.Context, exyron.Claim, exyron.Failure) error
	release   func(context.Context, []exyron.Claim, bool) ([]string, error)
	confirm   func(context.Context, []exyron.Claim) ([]string, error)
	recover   func(context.Context, string, time.Duration) ([]string, error)
	promote   func(context.Context, int) (int, time.Time, error)
	job       func(context.Context, string) (*exyron.Job, error)
	close     func() error
	pause     func(context.Context, string) (bool, error)
	resume    func(context.Context, string) (bool, error)
	paused    func(context.Context, string) (bool, error)
	claimWait func(context.Context, string, int) ([]exyron.Claim, error)
	jobWait   func(context.Context, string) (*exyron.Job, error)
	chain     func(context.Context, exyron.Claim, json.RawMessage, string) (*exyron.Claim, error)
}

func newBroken() *broken {
	s := memstore.New()
	return &broken{
		s, s.Enqueue, s.Claim, s.Complete, s.Fail, s.Release, s.Confirm, s.Recover, s.Promote,
		s.Job, s.Close, s.Pause, s.Resume, s.Paused, s.ClaimWait, s.JobWait, s.CompleteAndClaim,
	}
}

func (b *broken) Enqueue(ctx context.Context, jobs ...*exyron.Job) error {
	return b.enqueue(ctx, jobs...)
}

func (b *broken) Claim(ctx context.Context, queue string, limit int) ([]exyron.Claim, error) {
	return b.claim(ctx, queue, limit)
}

func (b *broken) Complete(ctx context.Context, claim exyron.Claim, result json.RawMessage) error {
	return b.complete(ctx, claim, result)
}

func (b *broken) Fail(ctx context.Context, claim exyron.Claim, failure exyron.Failure) error {
	return b.fail(ctx, claim, failure)
}

func (b *broken) Release(ctx context.Context, claims []exyron.Claim, count bool) ([]string, error) {
	return b.release(ctx, claims, count)
}

func (b *broken) Confirm(ctx context.Context, claims []exyron.Claim) ([]string, error) {
	return b.confirm(ctx, claims)
}

func (b *broken) Recover(ctx context.Context, queue string, d time.Duration) ([]string, error) {
	return b.recover(ctx, queue, d)
}

func (b *broken) Promote(ctx context.Context, limit int) (int, time.Time, error) {
	return b.promote(ctx, limit)
}
func (b *broken) Job(ctx context.Context, id string) (*exyron.Job, error) { return b.job(ctx, id) }
func (b *broken) Close() error                                            { return b.close() }
func (b *broken) Pause(ctx context.Context, queue string) (bool, error)   { return b.pause(ctx, queue) }

func (b *broken) Resume(ctx context.Context, queue string) (bool, error) { return b.resume(ctx, queue) }

func (b *broken) Paused(ctx context.Context, queue string) (bool, error) { return b.paused(ctx, queue) }

func (b *broken) ClaimWait(ctx context.Context, queue string, limit int) ([]exyron.Claim, error) {
	return b.claimWait(ctx, queue, limit)
}

func (b *broken) JobWait(ctx context.Context, id string) (*exyron.Job, error) {
	return b.jobWait(ctx, id)
}

func (b *broken) CompleteAndClaim(ctx context.Context, claim exyron.Claim, result json.RawMessage, queue string) (*exyron.Claim, error) {
	return b.chain(ctx, claim, result, queue)
}

// faults returns, for the name of a promise, stores that break it, by what they do wrong.
func faults() map[string]map[string]func(*broken) {
	return map[string]map[string]func(*broken){
		"Enqueue/keeps every field": {
			"loses the result": changeAdded(func(j *exyron.Job) { j.Result = nil }),
		},
		"Enqueue/keeps apart unset and empty": {
			"stores empty text as unset": changeAdded(func(j *exyron.Job) {
				if j.TenantID != nil && *j.TenantID == "" {
					j.TenantID = nil
				}
			}),
		},
		"Enqueue/status": {
			"makes a delayed job ready": changeAdded(func(j *exyron.Job) { j.RunAt = time.Time{} }),
			"cuts RunAt to the millisecond": changeAdded(func(j *exyron.Job) {
				j.RunAt = j.RunAt.Truncate(time.Millisecond)
			}),
		},
		"Enqueue/refuses invalid jobs": {
			"adds the jobs before the invalid one": func(b *broken) {
				b.enqueue = func(ctx context.Context, jobs ...*exyron.Job) error {
					for _, job := range jobs {
						if err := b.Store.Enqueue(ctx, job); err != nil {
							return err
						}
					}
					return nil
				}
			},
			"rounds a priority": changeAdded(func(j *exyron.Job) { j.Priority = math.Trunc(j.Priority) }),
			"cannot say whether a job was added": func(b *broken) {
				b.job = func(context.Context, string) (*exyron.Job, error) { return nil, errUnreadable }
			},
		},
		"Enqueue/an id is taken for good": {
			"says nothing when the id is taken": func(b *broken) {
				b.enqueue = func(ctx context.Context, jobs ...*exyron.Job) error {
					if err := b.Store.Enqueue(ctx, jobs...); !errors.Is(err, exyron.ErrJobExists) {
						return err
					}
					return nil
				}
			},
		},
		"Enqueue/an id twice in a call": {
			"says nothing about it": func(b *broken) {
				b.enqueue = func(ctx context.Context, jobs ...*exyron.Job) error {
					for _, job := range jobs {
						if err := b.Store.Enqueue(ctx, job); err != nil && !errors.Is(err, exyron.ErrJobExists) {
							return err
						}
					}
					return nil
				}
			},
		},
		"Enqueue/copies": {
			"sets the status of the caller's job": func(b *broken) {
				b.enqueue = func(ctx context.Context, jobs ...*exyron.Job) error {
					err := b.Store.Enqueue(ctx, jobs...)
					for _, job := range jobs {
						job.Status = exyron.StatusScheduled
					}
					return err
				}
			},
			"keeps the caller's payload": func(b *broken) {
				kept := map[string]json.RawMessage{}
				b.enqueue = func(ctx context.Context, jobs ...*exyron.Job) error {
					for _, job := range jobs {
						kept[job.ID] = job.Payload
					}
					return b.Store.Enqueue(ctx, jobs...)
				}
				b.job = func(ctx context.Context, id string) (*exyron.Job, error) {
					job, err := b.Store.Job(ctx, id)
					if err == nil {
						job.Payload = slices.Clone(kept[id])
					}
					return job, err
				}
			},
		},
		"Job/not found": {
			"returns nothing": func(b *broken) {
				b.job = func(ctx context.Context, id string) (*exyron.Job, error) {
					job, err := b.Store.Job(ctx, id)
					if errors.Is(err, exyron.ErrJobNotFound) {
						return nil, nil
					}
					return job, err
				}
			},
		},
		"Job/copies": {
			"gives out its own job": func(b *broken) {
				own := map[string]*exyron.Job{}
				b.job = func(ctx context.Context, id string) (*exyron.Job, error) {
					if own[id] == nil {
						job, err := b.Store.Job(ctx, id)
						if err != nil {
							return nil, err
						}
						own[id] = job
					}
					return own[id], nil
				}
			},
		},
		"Claim/marks the job": {
			"gives no token": changeClaimed(func(c *exyron.Claim) { c.Token = "" }),
		},
		"Claim/order": {
			"ignores priorities":      changeAdded(func(j *exyron.Job) { j.Priority = 0 }),
			"adds the last job first": addBackwards,
			"returns the jobs of a call in another order": func(b *broken) {
				b.claim = func(ctx context.Context, queue string, limit int) ([]exyron.Claim, error) {
					claims, err := b.Store.Claim(ctx, queue, limit)
					slices.Reverse(claims)
					return claims, err
				}
			},
		},
		"Claim/order in a millisecond": {
			"adds the last job first": addBackwards,
		},
		"Claim/limit": {
			"claims one more": func(b *broken) {
				b.claim = func(ctx context.Context, queue string, limit int) ([]exyron.Claim, error) {
					return b.Store.Claim(ctx, queue, limit+1)
				}
			},
			"takes no limit for no end": func(b *broken) {
				b.claim = func(ctx context.Context, queue string, limit int) ([]exyron.Claim, error) {
					if limit < 0 {
						limit = 1000
					}
					return b.Store.Claim(ctx, queue, limit)
				}
			},
		},
		"Claim/one queue": {
			"mixes up queues with odd names": func(b *broken) {
				plain := func(name string) string { return strings.TrimRight(name, "*队列 ") }
				b.enqueue = func(ctx context.Context, jobs ...*exyron.Job) error {
					for _, job := range jobs {
						job := *job
						job.Queue = plain(job.Queue)
						if err := b.Store.Enqueue(ctx, &job); err != nil {
							return err
						}
					}
					return nil
				}
				b.claim = func(ctx context.Context, queue string, limit int) ([]exyron.Claim, error) {
					return b.Store.Claim(ctx, plain(queue), limit)
				}
			},
		},
		"Claim/one caller": {
			"hands a job to two callers now and then": func(b *broken) {
				var mu sync.Mutex
				var last []exyron.Claim
				b.claim = func(ctx context.Context, queue string, limit int) ([]exyron.Claim, error) {
					mu.Lock()
					defer mu.Unlock()
					if len(last) > 0 {
						claims := last
						last = nil
						return claims, nil
					}
					claims, err := b.Store.Claim(ctx, queue, limit)
					last = claims
					return claims, err
				}
				b.complete = func(ctx context.Context, claim exyron.Claim, result json.RawMessage) error {
					if err := b.Store.Complete(ctx, claim, result); !errors.Is(err, exyron.ErrClaimLost) {
						return err
					}
					return nil
				}
			},
		},
		"Claim/new token": {
			"takes the id for a token": func(b *broken) { idAsToken(b) },
		},
		"Claim/copies": {
			"gives out its own job": func(b *broken) {
				own := map[string]*exyron.Job{}
				b.claim = func(ctx context.Context, queue string, limit int) ([]exyron.Claim, error) {
					claims, err := b.Store.Claim(ctx, queue, limit)
					for _, claim := range claims {
						own[claim.Job.ID] = claim.Job
					}
					return claims, err
				}
				b.job = func(ctx context.Context, id string) (*exyron.Job, error) {
					if job := own[id]; job != nil {
						job := *job
						job.Payload, job.Meta, job.Result = slices.Clone(job.Payload), slices.Clone(job.Meta), slices.Clone(job.Result)
						return &job, nil
					}
					return b.Store.Job(ctx, id)
				}
			},
		},
		"Claim/invalid queue": {
			"finds no jobs in it": func(b *broken) {
				b.claim = func(ctx context.Context, queue string, limit int) ([]exyron.Claim, error) {
					if exyron.CheckQueue(queue) != nil {
						return nil, nil
					}
					return b.Store.Claim(ctx, queue, limit)
				}
			},
		},
		"Complete/refuses invalid results": {
			"finishes the claim despite refusing the result": func(b *broken) {
				b.complete = func(ctx context.Context, claim exyron.Claim, result json.RawMessage) error {
					if err := exyron.CheckResult(result); err != nil {
						_ = b.Store.Complete(ctx, claim, nil)
						return err
					}
					return b.Store.Complete(ctx, claim, result)
				}
			},
		},
		"Complete/stores the result": {
			"loses a result of null": changeResult(func(result json.RawMessage) json.RawMessage {
				if string(result) == "null" {
					return nil
				}
				return result
			}),
			"keeps the caller's slice": func(b *broken) {
				results := map[string]json.RawMessage{}
				b.complete = func(ctx context.Context, claim exyron.Claim, result json.RawMessage) error {
					results[claim.Job.ID] = result
					return b.Store.Complete(ctx, claim, result)
				}
				b.job = func(ctx context.Context, id string) (*exyron.Job, error) {
					job, err := b.Store.Job(ctx, id)
					if err == nil && results[id] != nil {
						job.Result = results[id]
					}
					return job, err
				}
			},
		},
		"Complete/without a result": {
			"stores null": changeResult(func(result json.RawMessage) json.RawMessage {
				if len(result) == 0 {
					return json.RawMessage("null")
				}
				return result
			}),
		},
		"Fail/another run at once": {
			"waits a second first": changeFailure(func(f *exyron.Failure) { f.Delay = max(f.Delay, time.Second) }),
			"forgets the reason":   changeFailure(func(f *exyron.Failure) { f.Err = nil }),
		},
		"Fail/another run later": {
			"takes the delay for less": changeFailure(func(f *exyron.Failure) { f.Delay /= 2 }),
		},
		"Fail/fractional delay": {
			"cuts the fraction": changeFailure(func(f *exyron.Failure) {
				f.Delay = f.Delay.Truncate(time.Millisecond)
			}),
			"cuts the fraction, but waits 1ms at least": changeFailure(func(f *exyron.Failure) {
				if f.Delay > 0 {
					f.Delay = max(f.Delay.Truncate(time.Millisecond), time.Millisecond)
				}
			}),
		},
		"Fail/without another run": {
			"runs it again": changeFailure(func(f *exyron.Failure) { f.Status = exyron.StatusPending }),
			"does not tell dead from failed": changeFailure(func(f *exyron.Failure) {
				if f.Status == exyron.StatusFailed {
					f.Status = exyron.StatusDead
				}
			}),
		},
		"Fail/reason": {
			"clears the last reason": changeFailure(func(f *exyron.Failure) {
				if f.Err == nil {
					f.Err = errors.New("")
				}
			}),
			"takes empty text for no reason": changeFailure(func(f *exyron.Failure) {
				if f.Err != nil && f.Err.Error() == "" {
					f.Err = nil
				}
			}),
		},
		"Fail/any text": {
			"refuses a zero byte": func(b *broken) {
				b.fail = func(ctx context.Context, claim exyron.Claim, failure exyron.Failure) error {
					if failure.Err != nil && strings.Contains(failure.Err.Error(), "\x00") {
						return errors.New("invalid byte sequence for encoding UTF8: 0x00")
					}
					return b.Store.Fail(ctx, claim, failure)
				}
			},
		},
		"Fail/invalid status": {
			"takes any other for dead": changeFailure(func(f *exyron.Failure) {
				if f.Status != exyron.StatusPending {
					f.Status = exyron.StatusDead
				}
			}),
		},
		"Release/place": {
			"puts jobs at the end": func(b *broken) { releaseBehind(b) },
			"counts an attempt": func(b *broken) {
				b.release = func(ctx context.Context, claims []exyron.Claim, _ bool) ([]string, error) {
					return b.Store.Release(ctx, claims, true)
				}
			},
		},
		"Release/counts an attempt": {
			"never counts": func(b *broken) {
				b.release = func(ctx context.Context, claims []exyron.Claim, _ bool) ([]string, error) {
					return b.Store.Release(ctx, claims, false)
				}
			},
		},
		"Release/only held jobs": {
			"returns every id": func(b *broken) {
				b.release = func(ctx context.Context, claims []exyron.Claim, count bool) ([]string, error) {
					_, err := b.Store.Release(ctx, claims, count)
					return ids(claims), err
				}
			},
		},
		"Token/wrong": {
			"does not look at the token": func(b *broken) { ignoreTokens(b) },
		},
		"Token/unknown job": {
			"takes a missing job for a completed one": func(b *broken) {
				b.complete = func(ctx context.Context, claim exyron.Claim, result json.RawMessage) error {
					if _, err := b.Store.Job(ctx, claim.Job.ID); errors.Is(err, exyron.ErrJobNotFound) {
						return nil
					}
					return b.Store.Complete(ctx, claim, result)
				}
			},
		},
		"Token/wrong queue": {
			"confirms a claim whatever queue it names": func(b *broken) {
				b.confirm = func(ctx context.Context, claims []exyron.Claim) ([]string, error) {
					return b.Store.Confirm(ctx, inOwnQueues(ctx, b, claims))
				}
			},
			"releases a claim whatever queue it names": func(b *broken) {
				b.release = func(ctx context.Context, claims []exyron.Claim, count bool) ([]string, error) {
					return b.Store.Release(ctx, inOwnQueues(ctx, b, claims), count)
				}
			},
		},
		"Token/one outcome": {
			"looks first and writes later": func(b *broken) {
				b.fail = func(ctx context.Context, claim exyron.Claim, failure exyron.Failure) error {
					time.Sleep(time.Millisecond)
					return b.Store.Fail(ctx, claim, failure)
				}
				b.complete = func(ctx context.Context, claim exyron.Claim, result json.RawMessage) error {
					job, err := b.Store.Job(ctx, claim.Job.ID)
					if err != nil || job.Status != exyron.StatusActive {
						return exyron.ErrClaimLost
					}
					time.Sleep(2 * time.Millisecond)
					_ = b.Store.Complete(ctx, claim, result)
					return nil
				}
			},
		},
		"Token/of a job that was completed": {
			"says that the second call worked": func(b *broken) {
				b.complete = func(ctx context.Context, claim exyron.Claim, result json.RawMessage) error {
					err := b.Store.Complete(ctx, claim, result)
					if job, _ := b.Store.Job(ctx, claim.Job.ID); job != nil && job.Status == exyron.StatusCompleted {
						return nil
					}
					return err
				}
			},
		},
		"Token/of a job that waits for another run": {
			"completes a job that waits": func(b *broken) { completeWaiting(b) },
		},
		"Token/of a job that is ready for another run": {
			"takes the job from its new holder": func(b *broken) { idAsToken(b) },
		},
		"Token/of a job that is dead": {
			"says that the second call worked": failTwice(exyron.StatusDead),
		},
		"Token/of a job that failed": {
			"says that the second call worked": failTwice(exyron.StatusFailed),
		},
		"Token/of a job that was released": {
			"confirms it all the same": func(b *broken) {
				b.confirm = func(ctx context.Context, claims []exyron.Claim) ([]string, error) {
					_, err := b.Store.Confirm(ctx, claims)
					return nil, err
				}
			},
		},
		"Token/of a job that was recovered": {
			"takes the job from its new holder": func(b *broken) { idAsToken(b) },
		},
		"Confirm/names lost jobs": {
			"names those it has": func(b *broken) {
				b.confirm = func(ctx context.Context, claims []exyron.Claim) ([]string, error) {
					lost, err := b.Store.Confirm(ctx, claims)
					return slices.DeleteFunc(ids(claims), func(id string) bool { return slices.Contains(lost, id) }), err
				}
			},
		},
		"Recover/puts back": {
			"finds none": func(b *broken) {
				b.recover = func(context.Context, string, time.Duration) ([]string, error) { return nil, nil }
			},
			"counts an attempt": func(b *broken) {
				var active []exyron.Claim
				b.claim = func(ctx context.Context, queue string, limit int) ([]exyron.Claim, error) {
					claims, err := b.Store.Claim(ctx, queue, limit)
					active = append(active, claims...)
					return claims, err
				}
				b.recover = func(ctx context.Context, _ string, _ time.Duration) ([]string, error) {
					return b.Store.Release(ctx, active, true)
				}
			},
		},
		"Recover/one queue": {
			"recovers all queues": func(b *broken) {
				queues := map[string]bool{}
				b.claim = func(ctx context.Context, queue string, limit int) ([]exyron.Claim, error) {
					queues[queue] = true
					return b.Store.Claim(ctx, queue, limit)
				}
				b.recover = func(ctx context.Context, _ string, d time.Duration) (all []string, _ error) {
					for queue := range queues {
						recovered, err := b.Store.Recover(ctx, queue, d)
						if err != nil {
							return nil, err
						}
						all = append(all, recovered...)
					}
					return all, nil
				}
			},
		},
		"Recover/confirmed jobs": {
			"goes by how long a job runs": func(b *broken) {
				b.confirm = func(context.Context, []exyron.Claim) ([]string, error) { return nil, nil }
			},
			"takes back all at once": func(b *broken) {
				b.recover = func(ctx context.Context, queue string, _ time.Duration) ([]string, error) {
					return b.Store.Recover(ctx, queue, 0)
				}
			},
		},
		"Promote/not before it is due": {
			"is 100ms early": changeAdded(func(j *exyron.Job) {
				if !j.RunAt.IsZero() {
					j.RunAt = j.RunAt.Add(-100 * time.Millisecond)
				}
			}),
			"loses delayed jobs": func(b *broken) {
				b.promote = func(ctx context.Context, _ int) (int, time.Time, error) { return b.Store.Promote(ctx, 0) }
			},
		},
		"Promote/earliest first": {
			"moves the last one first": func(b *broken) {
				var mu sync.Mutex
				var due []time.Time
				b.enqueue = func(ctx context.Context, jobs ...*exyron.Job) error {
					mu.Lock()
					defer mu.Unlock()
					for _, job := range jobs {
						due = append(due, job.RunAt)
					}
					slices.Reverse(due)
					for i, job := range jobs {
						job := *job
						job.RunAt = due[i]
						if err := b.Store.Enqueue(ctx, &job); err != nil {
							return err
						}
					}
					return nil
				}
			},
			"has no limit": func(b *broken) {
				b.promote = func(ctx context.Context, _ int) (int, time.Time, error) { return b.Store.Promote(ctx, 1000) }
			},
		},
		"Promote/next": {
			"does not know": func(b *broken) {
				b.promote = func(ctx context.Context, limit int) (int, time.Time, error) {
					promoted, _, err := b.Store.Promote(ctx, limit)
					return promoted, time.Time{}, err
				}
			},
			"forgets about other runs": func(b *broken) {
				var first time.Time
				b.promote = func(ctx context.Context, limit int) (int, time.Time, error) {
					promoted, next, err := b.Store.Promote(ctx, limit)
					if first.IsZero() {
						first = next
					}
					return promoted, first, err
				}
			},
			"always says now": func(b *broken) {
				b.promote = func(ctx context.Context, limit int) (int, time.Time, error) {
					promoted, _, err := b.Store.Promote(ctx, limit)
					return promoted, time.Now(), err
				}
			},
		},
		"Context/over before the call": {
			"does not look at the context": func(b *broken) {
				b.enqueue = func(ctx context.Context, jobs ...*exyron.Job) error {
					return b.Store.Enqueue(context.WithoutCancel(ctx), jobs...)
				}
			},
			"hides the error of the context": func(b *broken) {
				b.claim = func(ctx context.Context, queue string, limit int) ([]exyron.Claim, error) {
					claims, err := b.Store.Claim(ctx, queue, limit)
					if err != nil {
						err = errors.New("the connection was closed")
					}
					return claims, err
				}
			},
		},
		"Context/ends during a call": {
			"drops the rest of a call": func(b *broken) {
				b.claim = func(ctx context.Context, queue string, limit int) ([]exyron.Claim, error) {
					if deadline, ok := ctx.Deadline(); !ok || time.Until(deadline) > 2*time.Millisecond {
						return b.Store.Claim(ctx, queue, limit)
					}
					base := context.WithoutCancel(ctx)
					claims, err := b.Store.Claim(base, queue, limit)
					if err != nil {
						return nil, err
					}
					<-ctx.Done()
					for _, claim := range claims {
						_ = b.Store.Complete(base, claim, nil)
					}
					return nil, ctx.Err()
				}
			},
		},
		"Close/ends the store": {
			"goes on": func(b *broken) { b.close = func() error { return nil } },
			"cannot be closed twice": func(b *broken) {
				closed := false
				b.close = func() error {
					if closed {
						return exyron.ErrStoreClosed
					}
					closed = true
					return b.Store.Close()
				}
			},
		},
		"Pause/one queue": {
			"does not pause": func(b *broken) {
				b.pause = func(context.Context, string) (bool, error) { return true, nil }
			},
			"pauses all queues": func(b *broken) {
				paused := false
				b.pause = func(ctx context.Context, queue string) (bool, error) {
					paused = true
					return b.Store.Pause(ctx, queue)
				}
				b.claim = func(ctx context.Context, queue string, limit int) ([]exyron.Claim, error) {
					if paused {
						return nil, nil
					}
					return b.Store.Claim(ctx, queue, limit)
				}
			},
		},
		"Pause/changes": {
			"always says that it did": func(b *broken) {
				b.pause = func(ctx context.Context, queue string) (bool, error) {
					_, err := b.Store.Pause(ctx, queue)
					return true, err
				}
			},
		},
		"Pause/everything else goes on": {
			"does not recover": func(b *broken) {
				b.recover = func(ctx context.Context, queue string, d time.Duration) ([]string, error) {
					if paused, _ := b.Store.Paused(ctx, queue); paused {
						return nil, nil
					}
					return b.Store.Recover(ctx, queue, d)
				}
			},
			"refuses outcomes": func(b *broken) {
				b.complete = func(ctx context.Context, claim exyron.Claim, result json.RawMessage) error {
					if paused, _ := b.Store.Paused(ctx, claim.Job.Queue); paused {
						return errors.New("the queue is paused")
					}
					return b.Store.Complete(ctx, claim, result)
				}
			},
		},
		"ClaimWait/job is there": {
			"returns nothing": func(b *broken) {
				b.claimWait = func(context.Context, string, int) ([]exyron.Claim, error) { return nil, nil }
			},
		},
		"ClaimWait/limit": {
			"takes a job all the same": func(b *broken) {
				b.claimWait = func(ctx context.Context, queue string, limit int) ([]exyron.Claim, error) {
					return b.Store.ClaimWait(ctx, queue, max(limit, 1))
				}
			},
		},
		"ClaimWait/context": {
			"hides the end of the context": func(b *broken) {
				b.claimWait = func(ctx context.Context, queue string, limit int) ([]exyron.Claim, error) {
					claims, err := b.Store.ClaimWait(ctx, queue, limit)
					if ctx.Err() != nil {
						return nil, nil
					}
					return claims, err
				}
			},
			"goes on waiting behind the caller's back": func(b *broken) {
				b.claimWait = func(ctx context.Context, queue string, limit int) ([]exyron.Claim, error) {
					result := make(chan waitResult, 1)
					go func() {
						claims, err := b.Store.ClaimWait(context.WithoutCancel(ctx), queue, limit)
						result <- waitResult{claims, err}
					}()
					select {
					case r := <-result:
						return r.claims, r.err
					case <-ctx.Done():
						return nil, ctx.Err()
					}
				}
			},
		},
		"ClaimWait/context and job at once": {
			"loses the job": func(b *broken) {
				b.claimWait = func(ctx context.Context, queue string, limit int) ([]exyron.Claim, error) {
					claims, err := b.Store.ClaimWait(ctx, queue, limit)
					if time.Sleep(time.Millisecond); ctx.Err() != nil {
						return nil, ctx.Err()
					}
					return claims, err
				}
			},
		},
		"ClaimWait/several calls": {
			"returns from all with one job": func(b *broken) {
				var mu sync.Mutex
				var first []exyron.Claim
				b.claimWait = func(ctx context.Context, queue string, limit int) ([]exyron.Claim, error) {
					mu.Lock()
					defer mu.Unlock()
					if first == nil {
						claims, err := b.Store.ClaimWait(ctx, queue, limit)
						if err != nil {
							return nil, err
						}
						first = claims
					}
					return first, nil
				}
			},
		},
		"ClaimWait/pause": {
			"does not see the pause": func(b *broken) { waitThroughPause(b) },
		},
		"ClaimWait/Close": {
			"returns nothing": func(b *broken) {
				b.claimWait = func(ctx context.Context, queue string, limit int) ([]exyron.Claim, error) {
					claims, _ := b.Store.ClaimWait(ctx, queue, limit)
					return claims, nil
				}
			},
		},
		"CompleteAndClaim/does both": {
			"claims nothing": func(b *broken) {
				b.chain = func(ctx context.Context, claim exyron.Claim, result json.RawMessage, _ string) (*exyron.Claim, error) {
					return nil, b.Store.Complete(ctx, claim, result)
				}
			},
			"loses the result": func(b *broken) {
				b.chain = func(ctx context.Context, claim exyron.Claim, _ json.RawMessage, queue string) (*exyron.Claim, error) {
					return b.Store.CompleteAndClaim(ctx, claim, nil, queue)
				}
			},
			"does not complete": func(b *broken) {
				b.chain = func(ctx context.Context, _ exyron.Claim, _ json.RawMessage, queue string) (*exyron.Claim, error) {
					return claimNext(ctx, b, queue, 1)
				}
			},
			"claims more jobs than it returns": func(b *broken) {
				b.chain = func(ctx context.Context, claim exyron.Claim, result json.RawMessage, queue string) (*exyron.Claim, error) {
					if err := b.Store.Complete(ctx, claim, result); err != nil {
						return nil, err
					}
					return claimNext(ctx, b, queue, 5)
				}
			},
			"returns no good token": func(b *broken) {
				b.chain = func(ctx context.Context, claim exyron.Claim, result json.RawMessage, queue string) (*exyron.Claim, error) {
					next, err := b.Store.CompleteAndClaim(ctx, claim, result, queue)
					if next != nil {
						next.Token = ""
					}
					return next, err
				}
			},
		},
		"CompleteAndClaim/no next job": {
			"returns an error": func(b *broken) {
				b.chain = func(ctx context.Context, claim exyron.Claim, result json.RawMessage, queue string) (*exyron.Claim, error) {
					next, err := b.Store.CompleteAndClaim(ctx, claim, result, queue)
					if next == nil && err == nil {
						err = errors.New("there is no job")
					}
					return next, err
				}
			},
		},
		"CompleteAndClaim/another queue": {
			"claims from the queue of the job": func(b *broken) {
				b.chain = func(ctx context.Context, claim exyron.Claim, result json.RawMessage, _ string) (*exyron.Claim, error) {
					return b.Store.CompleteAndClaim(ctx, claim, result, claim.Job.Queue)
				}
			},
		},
		"CompleteAndClaim/refused": {
			"claims all the same":   claimFirst,
			"says nothing about it": chainInsteadOf(exyron.ErrClaimLost, nil),
		},
		"CompleteAndClaim/invalid result": {
			"claims all the same": claimFirst,
			"completes without the result": func(b *broken) {
				b.chain = func(ctx context.Context, claim exyron.Claim, result json.RawMessage, queue string) (*exyron.Claim, error) {
					if err := exyron.CheckResult(result); err != nil {
						_ = b.Store.Complete(ctx, claim, nil)
						return nil, err
					}
					return b.Store.CompleteAndClaim(ctx, claim, result, queue)
				}
			},
		},
		"CompleteAndClaim/invalid queue": {
			"completes before it looks": func(b *broken) {
				b.chain = func(ctx context.Context, claim exyron.Claim, result json.RawMessage, queue string) (*exyron.Claim, error) {
					if err := b.Store.Complete(ctx, claim, result); err != nil {
						return nil, err
					}
					return claimNext(ctx, b, queue, 1)
				}
			},
			"finds no jobs in it": chainInsteadOf(exyron.ErrInvalidQueue, nil),
		},
		"CompleteAndClaim/pause": {
			"does not see the pause": func(b *broken) {
				b.chain = func(ctx context.Context, claim exyron.Claim, result json.RawMessage, queue string) (*exyron.Claim, error) {
					if changed, _ := b.Store.Resume(ctx, queue); changed {
						defer func() { _, _ = b.Store.Pause(ctx, queue) }()
					}
					return b.Store.CompleteAndClaim(ctx, claim, result, queue)
				}
			},
			"refuses to complete": func(b *broken) {
				b.chain = func(ctx context.Context, claim exyron.Claim, result json.RawMessage, queue string) (*exyron.Claim, error) {
					if paused, _ := b.Store.Paused(ctx, queue); paused {
						return nil, errors.New("the queue is paused")
					}
					return b.Store.CompleteAndClaim(ctx, claim, result, queue)
				}
			},
		},
		"CompleteAndClaim/cut short": {
			"drops the next job": func(b *broken) {
				b.chain = func(ctx context.Context, claim exyron.Claim, result json.RawMessage, queue string) (*exyron.Claim, error) {
					base := context.WithoutCancel(ctx)
					next, err := b.Store.CompleteAndClaim(base, claim, result, queue)
					if err != nil {
						return nil, err
					}
					<-ctx.Done()
					if next != nil {
						_ = b.Store.Complete(base, *next, nil)
					}
					return nil, ctx.Err()
				}
			},
			"returns the next job with an error": func(b *broken) {
				b.chain = func(ctx context.Context, claim exyron.Claim, result json.RawMessage, queue string) (*exyron.Claim, error) {
					next, err := b.Store.CompleteAndClaim(context.WithoutCancel(ctx), claim, result, queue)
					if err == nil {
						<-ctx.Done()
						err = ctx.Err()
					}
					return next, err
				}
			},
		},
		"JobWait/not found": {
			"waits for the job to come": func(b *broken) {
				b.jobWait = func(ctx context.Context, id string) (*exyron.Job, error) {
					for {
						if job, err := b.Store.JobWait(ctx, id); !errors.Is(err, exyron.ErrJobNotFound) {
							return job, err
						}
						time.Sleep(time.Millisecond)
					}
				}
			},
		},
		"JobWait/is completed already": {"waits for the next end": func(b *broken) { missEnd(b) }},
		"JobWait/is dead already":      {"waits for the next end": func(b *broken) { missEnd(b) }},
		"JobWait/is failed already":    {"waits for the next end": func(b *broken) { missEnd(b) }},
		"JobWait/becomes completed": {
			"looks only once": func(b *broken) { missOutcome(b, exyron.StatusCompleted) },
			"loses the result": func(b *broken) {
				b.jobWait = func(ctx context.Context, id string) (*exyron.Job, error) {
					job, err := b.Store.JobWait(ctx, id)
					if job != nil {
						job.Result = nil
					}
					return job, err
				}
			},
		},
		"JobWait/becomes dead":   {"does not know this end": func(b *broken) { missOutcome(b, exyron.StatusDead) }},
		"JobWait/becomes failed": {"does not know this end": func(b *broken) { missOutcome(b, exyron.StatusFailed) }},
		"JobWait/other runs": {
			"returns after the first run": func(b *broken) {
				b.jobWait = func(ctx context.Context, id string) (*exyron.Job, error) {
					for ran := false; ctx.Err() == nil; {
						job, err := b.Store.Job(ctx, id)
						active := err == nil && job.Status == exyron.StatusActive
						if err != nil || (ran && !active) {
							return job, err
						}
						ran = active
						time.Sleep(time.Millisecond)
					}
					return nil, ctx.Err()
				}
			},
		},
		"JobWait/several calls": {
			"gives all of them the same job": func(b *broken) {
				var mu sync.Mutex
				jobs := map[string]*exyron.Job{}
				b.jobWait = func(ctx context.Context, id string) (*exyron.Job, error) {
					job, err := b.Store.JobWait(ctx, id)
					mu.Lock()
					defer mu.Unlock()
					if jobs[id] == nil {
						jobs[id] = job
					}
					return jobs[id], err
				}
			},
			"returns from all with one job": func(b *broken) {
				end := make(chan *exyron.Job, 6)
				b.jobWait = func(ctx context.Context, id string) (*exyron.Job, error) {
					go func() {
						if job, err := b.Store.JobWait(ctx, id); err == nil {
							for range cap(end) {
								end <- job
							}
						}
					}()
					return <-end, nil
				}
			},
		},
		"JobWait/context": {
			"hides the end of the context": func(b *broken) {
				b.jobWait = func(ctx context.Context, id string) (*exyron.Job, error) {
					job, err := b.Store.JobWait(ctx, id)
					if ctx.Err() != nil {
						return b.Store.Job(context.WithoutCancel(ctx), id)
					}
					return job, err
				}
			},
		},
		"JobWait/Close": {
			"returns nothing": func(b *broken) {
				b.jobWait = func(ctx context.Context, id string) (*exyron.Job, error) {
					job, _ := b.Store.JobWait(ctx, id)
					return job, nil
				}
			},
		},
	}
}

// claimNext claims up to limit jobs and returns the first one.
func claimNext(ctx context.Context, b *broken, queue string, limit int) (*exyron.Claim, error) {
	claims, err := b.Store.Claim(ctx, queue, limit)
	if err != nil || len(claims) == 0 {
		return nil, err
	}
	return &claims[0], nil
}

// claimFirst claims the next job without a look at whether the completion works.
func claimFirst(b *broken) {
	b.chain = func(ctx context.Context, claim exyron.Claim, result json.RawMessage, queue string) (*exyron.Claim, error) {
		next, err := claimNext(ctx, b, queue, 1)
		if err != nil {
			return nil, err
		}
		if err := b.Store.Complete(ctx, claim, result); err != nil {
			return nil, err
		}
		return next, nil
	}
}

// chainInsteadOf replaces one error of CompleteAndClaim.
func chainInsteadOf(err, other error) func(*broken) {
	return func(b *broken) {
		b.chain = func(ctx context.Context, claim exyron.Claim, result json.RawMessage, queue string) (*exyron.Claim, error) {
			next, got := b.Store.CompleteAndClaim(ctx, claim, result, queue)
			if errors.Is(got, err) {
				got = other
			}
			return next, got
		}
	}
}

// missEnd lets a call that waits for a job overlook that it has ended before.
func missEnd(b *broken) {
	b.jobWait = func(ctx context.Context, id string) (*exyron.Job, error) {
		if job, err := b.Store.Job(ctx, id); err != nil || !job.Status.Ended() {
			return b.Store.JobWait(ctx, id)
		}
		<-ctx.Done()
		return nil, ctx.Err()
	}
}

// missOutcome lets a call that waits for a job overlook that it ends with this status.
func missOutcome(b *broken, status exyron.Status) {
	b.jobWait = func(ctx context.Context, id string) (*exyron.Job, error) {
		job, err := b.Store.JobWait(ctx, id)
		if err == nil && job.Status == status {
			<-ctx.Done()
			return nil, ctx.Err()
		}
		return job, err
	}
}

// addBackwards adds the jobs of a call in the reverse order.
func addBackwards(b *broken) {
	b.enqueue = func(ctx context.Context, jobs ...*exyron.Job) error {
		jobs = slices.Clone(jobs)
		slices.Reverse(jobs)
		return b.Store.Enqueue(ctx, jobs...)
	}
}

// changeAdded changes each job on its way into the store.
func changeAdded(change func(*exyron.Job)) func(*broken) {
	return func(b *broken) {
		b.enqueue = func(ctx context.Context, jobs ...*exyron.Job) error {
			changed := make([]*exyron.Job, len(jobs))
			for i, job := range jobs {
				job := *job
				change(&job)
				changed[i] = &job
			}
			return b.Store.Enqueue(ctx, changed...)
		}
	}
}

// changeClaimed changes each claim on its way out of the store.
func changeClaimed(change func(*exyron.Claim)) func(*broken) {
	return func(b *broken) {
		b.claim = func(ctx context.Context, queue string, limit int) ([]exyron.Claim, error) {
			claims, err := b.Store.Claim(ctx, queue, limit)
			for i := range claims {
				change(&claims[i])
			}
			return claims, err
		}
	}
}

func changeResult(change func(json.RawMessage) json.RawMessage) func(*broken) {
	return func(b *broken) {
		b.complete = func(ctx context.Context, claim exyron.Claim, result json.RawMessage) error {
			return b.Store.Complete(ctx, claim, change(result))
		}
	}
}

func changeFailure(change func(*exyron.Failure)) func(*broken) {
	return func(b *broken) {
		b.fail = func(ctx context.Context, claim exyron.Claim, failure exyron.Failure) error {
			change(&failure)
			return b.Store.Fail(ctx, claim, failure)
		}
	}
}

// tokens keeps the last good token of each job.
func tokens(b *broken) map[string]string {
	good := map[string]string{}
	b.claim = func(ctx context.Context, queue string, limit int) ([]exyron.Claim, error) {
		claims, err := b.Store.Claim(ctx, queue, limit)
		for _, claim := range claims {
			good[claim.Job.ID] = claim.Token
		}
		return claims, err
	}
	return good
}

// ignoreTokens takes any token for a job that is active.
func ignoreTokens(b *broken) {
	good := tokens(b)
	b.complete = func(ctx context.Context, claim exyron.Claim, result json.RawMessage) error {
		return b.Store.Complete(ctx, exyron.Claim{Job: claim.Job, Token: good[claim.Job.ID]}, result)
	}
	b.fail = func(ctx context.Context, claim exyron.Claim, failure exyron.Failure) error {
		return b.Store.Fail(ctx, exyron.Claim{Job: claim.Job, Token: good[claim.Job.ID]}, failure)
	}
}

// idAsToken gives a job the same token each time, so that an old claim is as good as a new one.
func idAsToken(b *broken) {
	ignoreTokens(b)
	claim := b.claim
	b.claim = func(ctx context.Context, queue string, limit int) ([]exyron.Claim, error) {
		claims, err := claim(ctx, queue, limit)
		for i := range claims {
			claims[i].Token = claims[i].Job.ID
		}
		return claims, err
	}
	b.release = func(ctx context.Context, claims []exyron.Claim, _ bool) ([]string, error) {
		return b.Store.Recover(ctx, claims[0].Job.Queue, 0)
	}
}

// inOwnQueues returns claims with the queue that each job is in, whatever queue they named.
func inOwnQueues(ctx context.Context, b *broken, claims []exyron.Claim) []exyron.Claim {
	own := slices.Clone(claims)
	for i, claim := range own {
		if stored, err := b.Store.Job(ctx, claim.Job.ID); err == nil {
			job := *claim.Job
			job.Queue = stored.Queue
			own[i].Job = &job
		}
	}
	return own
}

// completeWaiting looks at the token and not at the status.
func completeWaiting(b *broken) {
	completed := map[string]bool{}
	b.complete = func(ctx context.Context, claim exyron.Claim, result json.RawMessage) error {
		completed[claim.Job.ID] = true
		_ = b.Store.Complete(ctx, claim, result)
		return nil
	}
	b.job = func(ctx context.Context, id string) (*exyron.Job, error) {
		job, err := b.Store.Job(ctx, id)
		if err == nil && completed[id] {
			job.Status = exyron.StatusCompleted
		}
		return job, err
	}
}

func failTwice(status exyron.Status) func(*broken) {
	return func(b *broken) {
		b.fail = func(ctx context.Context, claim exyron.Claim, failure exyron.Failure) error {
			err := b.Store.Fail(ctx, claim, failure)
			if job, _ := b.Store.Job(ctx, claim.Job.ID); job != nil && job.Status == status {
				return nil
			}
			return err
		}
	}
}

// releaseBehind lets jobs that were released leave after all others.
func releaseBehind(b *broken) {
	var released []string
	b.release = func(ctx context.Context, claims []exyron.Claim, count bool) (_ []string, err error) {
		released, err = b.Store.Release(ctx, claims, count)
		return released, err
	}
	b.claim = func(ctx context.Context, queue string, limit int) ([]exyron.Claim, error) {
		claims, err := b.Store.Claim(ctx, queue, limit)
		slices.SortStableFunc(claims, func(x, y exyron.Claim) int {
			place := func(c exyron.Claim) int { return min(slices.Index(released, c.Job.ID), 0) }
			return place(x) - place(y)
		})
		return claims, err
	}
}

// waitThroughPause lets a call that waits return a job of a paused queue.
func waitThroughPause(b *broken) {
	b.claimWait = func(ctx context.Context, queue string, limit int) ([]exyron.Claim, error) {
		for {
			if paused, _ := b.Store.Paused(ctx, queue); paused {
				_, _ = b.Store.Resume(ctx, queue)
				claims, err := b.Store.Claim(ctx, queue, limit)
				_, _ = b.Store.Pause(ctx, queue)
				if err != nil || len(claims) > 0 {
					return claims, err
				}
			}
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			time.Sleep(time.Millisecond)
		}
	}
}

// lookOnce lets a call that waits miss every job that arrives.
func lookOnce(b *broken) {
	b.claimWait = func(ctx context.Context, queue string, limit int) ([]exyron.Claim, error) {
		if claims, err := b.Store.Claim(ctx, queue, limit); err != nil || len(claims) > 0 {
			return claims, err
		}
		<-ctx.Done()
		return nil, ctx.Err()
	}
}

func TestFaultsAreFound(t *testing.T) {
	faults := faults()
	for _, p := range promises() {
		if strings.HasSuffix(p.name, "/unreadable job") { // see TestUnreadableJobs
			continue
		}
		stores := faults[p.name]
		if strings.HasPrefix(p.name, "ClaimWait/sees a job ") {
			stores = map[string]func(*broken){"looks only once": lookOnce}
		}
		delete(faults, p.name)
		if len(stores) == 0 {
			t.Errorf("no store breaks the promise %q, so nothing shows that its check works", p.name)
		}
		for name, change := range stores {
			t.Run(p.name+"/"+name, func(t *testing.T) {
				t.Parallel()
				store := newBroken()
				change(store)
				t.Cleanup(func() { _ = store.Store.Close() })
				r := run(t, p, store)
				if len(r.failures) == 0 {
					t.Fatalf("the check did not find the fault (skipped: %q)", r.skipped)
				}
				if !strings.HasPrefix(r.failures[0], "the store broke a promise: "+p.text+"\n") {
					t.Errorf("the report does not start with the promise:\n%s", r.failures[0])
				}
				t.Log(r.failures[0])
			})
		}
	}
	for name := range faults {
		t.Errorf("there is no promise %q", name)
	}
}

func TestCancellationWithStoreLatency(t *testing.T) {
	for _, delay := range []time.Duration{5 * time.Millisecond, 50 * time.Millisecond} {
		t.Run(delay.String(), func(t *testing.T) {
			t.Parallel()
			b := newBroken()
			b.enqueue = func(ctx context.Context, jobs ...*exyron.Job) error {
				time.Sleep(delay)
				return b.Store.Enqueue(ctx, jobs...)
			}
			b.claim = func(ctx context.Context, queue string, limit int) ([]exyron.Claim, error) {
				time.Sleep(delay)
				return b.Store.Claim(ctx, queue, limit)
			}
			b.complete = func(ctx context.Context, claim exyron.Claim, result json.RawMessage) error {
				time.Sleep(delay)
				return b.Store.Complete(ctx, claim, result)
			}
			b.recover = func(ctx context.Context, queue string, age time.Duration) ([]string, error) {
				time.Sleep(delay)
				return b.Store.Recover(ctx, queue, age)
			}
			b.job = func(ctx context.Context, id string) (*exyron.Job, error) {
				time.Sleep(delay)
				return b.Store.Job(ctx, id)
			}
			b.close = func() error {
				time.Sleep(delay)
				return b.Store.Close()
			}
			for _, p := range callPromises() {
				if p.name == "Context/ends during a call" {
					p.check(t, b, patience)
					return
				}
			}
			t.Fatal("missing cancellation check")
		})
	}
}

// Without a fault, the same store has to pass. Otherwise the faults prove nothing.
func TestIntactStore(t *testing.T) {
	for _, p := range promises() {
		t.Run(p.name, func(t *testing.T) {
			t.Parallel()
			if r := run(t, p, newBroken()); len(r.failures) > 0 {
				t.Error(r.failures)
			}
		})
	}
}

// What a store need not have is skipped, with a message that names it.
func TestOptionalParts(t *testing.T) {
	for _, p := range promises() {
		t.Run(p.name, func(t *testing.T) {
			t.Parallel()
			r := run(t, p, struct{ exyron.Storage }{memstore.New()})
			if len(r.failures) > 0 {
				t.Error(r.failures)
			}
			want := ""
			switch {
			case strings.HasPrefix(p.name, "ClaimWait/"):
				want = "exyron.Waiter"
			case strings.HasPrefix(p.name, "CompleteAndClaim/"):
				want = "exyron.CompleteClaimer"
			case strings.HasPrefix(p.name, "JobWait/"):
				want = "exyron.JobWaiter"
			case strings.HasPrefix(p.name, "Pause/"):
				want = "exyron.Pauser"
			case strings.HasSuffix(p.name, "/unreadable job"):
				want = "storagetest.Spoiler"
			}
			if !strings.Contains(r.skipped, want) || (r.skipped == "") != (want == "") {
				t.Errorf("the message for skipping is %q, want one about %q", r.skipped, want)
			}
		})
	}
}

// spoiled is a store with jobs that cannot be read, which a memstore never has.
type spoiled struct {
	*broken
	ids []string
}

func (s *spoiled) Spoil(_ context.Context, id string) error {
	s.ids = append(s.ids, id)
	return nil
}

// newSpoiled returns a store that does the right thing with unreadable jobs.
func newSpoiled() *spoiled {
	s := &spoiled{broken: newBroken()}
	readable := func(ctx context.Context, claims []exyron.Claim) []exyron.Claim {
		return slices.DeleteFunc(claims, func(claim exyron.Claim) bool {
			return slices.Contains(s.ids, claim.Job.ID) &&
				s.Store.Fail(ctx, claim, exyron.Failure{Status: exyron.StatusDead, Err: errUnreadable}) == nil
		})
	}
	s.claim = func(ctx context.Context, queue string, limit int) ([]exyron.Claim, error) {
		claims, err := s.Store.Claim(ctx, queue, limit)
		return readable(ctx, claims), err
	}
	s.claimWait = func(ctx context.Context, queue string, limit int) ([]exyron.Claim, error) {
		for {
			claims, err := s.Store.ClaimWait(ctx, queue, limit)
			if claims = readable(ctx, claims); err != nil || len(claims) > 0 {
				return claims, err
			}
		}
	}
	s.chain = func(ctx context.Context, claim exyron.Claim, result json.RawMessage, queue string) (*exyron.Claim, error) {
		next, err := s.Store.CompleteAndClaim(ctx, claim, result, queue)
		if next == nil || len(readable(ctx, []exyron.Claim{*next})) == 0 {
			return nil, err
		}
		return next, err
	}
	return s
}

var errUnreadable = errors.New("the stored payload is not valid JSON")

func TestUnreadableJobs(t *testing.T) {
	// Each of these lets one unreadable job stop the others.
	faults := map[string]func(*spoiled){
		"Claim/unreadable job": func(s *spoiled) {
			claim := s.claim
			s.claim = func(ctx context.Context, queue string, limit int) ([]exyron.Claim, error) {
				if len(s.ids) > 0 {
					return nil, errUnreadable
				}
				return claim(ctx, queue, limit)
			}
		},
		"Promote/unreadable job": func(s *spoiled) {
			s.promote = func(context.Context, int) (int, time.Time, error) { return 0, time.Time{}, errUnreadable }
		},
		"ClaimWait/unreadable job": func(s *spoiled) {
			s.claimWait = func(ctx context.Context, queue string, limit int) ([]exyron.Claim, error) {
				claims, err := s.Store.ClaimWait(ctx, queue, limit)
				for _, claim := range claims {
					if slices.Contains(s.ids, claim.Job.ID) {
						_ = s.Store.Fail(ctx, claim, exyron.Failure{Status: exyron.StatusDead, Err: errUnreadable})
						return nil, errUnreadable
					}
				}
				return claims, err
			}
		},
		"CompleteAndClaim/unreadable job": func(s *spoiled) {
			chain := s.chain
			s.chain = func(ctx context.Context, claim exyron.Claim, result json.RawMessage, queue string) (*exyron.Claim, error) {
				if len(s.ids) > 0 {
					return nil, errUnreadable
				}
				return chain(ctx, claim, result, queue)
			}
		},
	}
	for _, p := range promises() {
		if !strings.HasSuffix(p.name, "/unreadable job") {
			continue
		}
		t.Run(p.name, func(t *testing.T) {
			t.Parallel()
			if r := run(t, p, newSpoiled()); len(r.failures) > 0 || r.skipped != "" {
				t.Errorf("a store that does it right fails: %q %s", r.failures, r.skipped)
			}
			broken := newSpoiled()
			faults[p.name](broken)
			if r := run(t, p, broken); len(r.failures) == 0 {
				t.Error("the check did not find that one job stops the others")
			}
		})
	}
}

// A new field of Job has to be in the job that the checks use.
func TestFullJob(t *testing.T) {
	for _, field := range fields((&check{queue: "q"}).fullJob()) {
		if field.value == "not set" {
			t.Errorf("%s is not set in the job with every field", field.name)
		}
	}
}
