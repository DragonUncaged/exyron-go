package redisstore

import (
	"errors"
	"testing"
	"time"

	exyron "github.com/DragonUncaged/exyron-go"
)

// lossy is a store whose connection is cut during a call.
type lossy struct {
	area
	proxy  *proxy
	store  *Store
	direct *Store // to look at the result without the proxy
}

// eachCut runs a test for a connection that is lost before Redis has run a call, and for one that
// is lost after that.
func eachCut(t *testing.T, test func(t *testing.T, l lossy, ran bool)) {
	for name, ran := range map[string]bool{"before Redis ran it": false, "after Redis ran it": true} {
		t.Run(name, func(t *testing.T) {
			a := newArea(t)
			p := newProxy(t, a.url)
			l := lossy{area: a, proxy: p, store: a.open(p.url), direct: a.open("")}
			a.loadAll() // or the lost answer could be that a script is missing
			test(t, l, ran)
		})
	}
}

// during makes a call whose connection is cut at a command.
func (l lossy) during(command string, ran bool, call func() error) error {
	l.Helper()
	l.proxy.cut(command, ran)
	err := call()
	if !l.proxy.wasCut() {
		l.Fatalf("the connection was not cut at %s", command)
	}
	return err
}

// lost checks the error of a call that is not sent again.
func (l lossy) lost(err error) {
	l.Helper()
	if !errors.Is(err, errNoAnswer) {
		l.Fatalf("the error is %v, want one that says that there was no answer", err)
	}
}

func TestCutEnqueue(t *testing.T) {
	later := time.Now().Add(time.Hour)
	for name, change := range map[string]func(jobs []*exyron.Job){
		"one job":            func([]*exyron.Job) {},
		"one job for later":  func(jobs []*exyron.Job) { jobs[0].RunAt = later },
		"several jobs":       func([]*exyron.Job) {},
		"jobs and one later": func(jobs []*exyron.Job) { jobs[1].RunAt = later },
	} {
		t.Run(name, func(t *testing.T) {
			eachCut(t, func(t *testing.T, l lossy, ran bool) {
				jobs := []*exyron.Job{newJob(), newJob(), newJob()}
				if name == "one job" || name == "one job for later" {
					jobs = jobs[:1]
				}
				change(jobs)
				l.ok(l.during("EVALSHA", ran, func() error { return l.store.Enqueue(t.Context(), jobs...) }))

				claims, err := l.direct.Claim(t.Context(), "work", 10)
				l.ok(err)
				ready := 0
				for _, job := range jobs {
					want := exyron.StatusScheduled
					if job.RunAt.IsZero() {
						want = exyron.StatusActive
						ready++
					}
					if got := l.read(l.direct, job.ID).Status; got != want {
						t.Errorf("a job is %q, want %q", got, want)
					}
				}
				if len(claims) != ready {
					t.Errorf("%d jobs were claimed, want %d", len(claims), ready)
				}
			})
		})
	}
}

// The id belongs to another job, so the call is refused, whatever happened to the connection.
func TestCutEnqueueOfTakenID(t *testing.T) {
	for name, change := range map[string]func(*exyron.Job){
		"name":      func(job *exyron.Job) { job.Name = "other" },
		"queue":     func(job *exyron.Job) { job.Queue = "elsewhere" },
		"CreatedAt": func(job *exyron.Job) { job.CreatedAt = job.CreatedAt.Add(-time.Millisecond) },
	} {
		t.Run(name, func(t *testing.T) {
			eachCut(t, func(t *testing.T, l lossy, ran bool) {
				taken := l.add(l.direct)
				job, other := *taken, newJob()
				change(&job)
				l.is(l.during("EVALSHA", ran, func() error {
					return l.store.Enqueue(t.Context(), &job, other)
				}), exyron.ErrJobExists)
				if got := l.read(l.direct, taken.ID); got.Name != taken.Name || got.Queue != taken.Queue {
					t.Errorf("the job that had the id is now %+v", got)
				}
				l.read(l.direct, other.ID) // It was added all the same.
			})
		})
	}
}

func TestCutComplete(t *testing.T) {
	eachCut(t, func(t *testing.T, l lossy, ran bool) {
		job := l.add(l.direct)
		claim := l.claim(l.direct)
		complete := func() error { return l.store.Complete(t.Context(), claim, []byte("7")) }
		l.ok(l.during("EVALSHA", ran, complete))
		if got := l.read(l.direct, job.ID); got.Status != exyron.StatusCompleted || string(got.Result) != "7" {
			t.Errorf("the job is %q with the result %s", got.Status, got.Result)
		}
		// Without a lost connection, the same answer of the script is about another call.
		l.is(complete(), exyron.ErrClaimLost)
	})
}

func TestCutFail(t *testing.T) {
	for _, failure := range []exyron.Failure{
		{Status: exyron.StatusPending, Err: errors.New("no luck")},
		{Status: exyron.StatusPending, Err: errors.New("no luck"), Delay: time.Hour},
		{Status: exyron.StatusDead, Err: errors.New("no luck")},
		{Status: exyron.StatusFailed, Err: errors.New("no luck")},
	} {
		t.Run(string(failure.Status)+" "+failure.Delay.String(), func(t *testing.T) {
			eachCut(t, func(t *testing.T, l lossy, ran bool) {
				job := l.add(l.direct)
				claim := l.claim(l.direct)
				fail := func() error { return l.store.Fail(t.Context(), claim, failure) }
				l.ok(l.during("EVALSHA", ran, fail))
				attempt := 1
				if failure.Status == exyron.StatusPending {
					attempt = 2
				}
				got := l.read(l.direct, job.ID)
				if got.Status != failure.Status || got.Attempt != attempt || got.Error == nil || got.Error.Message != "no luck" {
					t.Errorf("the job is %q in attempt %d with the error %+v", got.Status, got.Attempt, got.Error)
				}
				l.is(fail(), exyron.ErrClaimLost)
			})
		})
	}
}

// A claim whose outcome was lost to somebody else stays lost.
func TestCutOutcomeOfLostClaim(t *testing.T) {
	eachCut(t, func(t *testing.T, l lossy, ran bool) {
		l.add(l.direct)
		old := l.claim(l.direct)
		_, err := l.direct.Recover(t.Context(), "work", 0)
		l.ok(err)
		held := l.claim(l.direct)
		l.is(l.during("EVALSHA", ran, func() error { return l.store.Complete(t.Context(), old, nil) }), exyron.ErrClaimLost)
		l.is(l.during("EVALSHA", ran, func() error {
			return l.store.Fail(t.Context(), old, exyron.Failure{Status: exyron.StatusDead})
		}), exyron.ErrClaimLost)
		l.ok(l.direct.Complete(t.Context(), held, nil))
	})
}

func TestCutClaim(t *testing.T) {
	eachCut(t, func(t *testing.T, l lossy, ran bool) {
		job := l.add(l.direct)
		l.lost(l.during("EVALSHA", ran, func() error {
			claims, err := l.store.Claim(t.Context(), "work", 1)
			if len(claims) > 0 {
				t.Errorf("Claim returned %d jobs with its error", len(claims))
			}
			return err
		}))
		recovered, err := l.store.Recover(t.Context(), "work", 0)
		if l.ok(err); (len(recovered) == 1) != ran {
			t.Errorf("the jobs %q were recovered", recovered)
		}
		if got := l.claim(l.store).Job; got.ID != job.ID || got.Attempt != 1 {
			t.Errorf("then the job %q was claimed for attempt %d", got.ID, got.Attempt)
		}
	})
}

func TestCutRelease(t *testing.T) {
	eachCut(t, func(t *testing.T, l lossy, ran bool) {
		l.add(l.direct)
		claims := []exyron.Claim{l.claim(l.direct)}
		l.lost(l.during("EVALSHA", ran, func() error {
			_, err := l.store.Release(t.Context(), claims, true)
			return err
		}))
		released, err := l.store.Release(t.Context(), claims, true)
		if l.ok(err); (len(released) == 0) != ran {
			t.Errorf("the second call released %q", released)
		}
		if got := l.claim(l.direct).Job.Attempt; got != 2 {
			t.Errorf("the job is in attempt %d, want 2", got)
		}
	})
}

func TestCutRecover(t *testing.T) {
	eachCut(t, func(t *testing.T, l lossy, ran bool) {
		l.add(l.direct)
		l.claim(l.direct)
		recoverAll := func() error { _, err := l.store.Recover(t.Context(), "work", 0); return err }
		l.lost(l.during("EVALSHA", ran, recoverAll))
		l.ok(recoverAll())
		l.claim(l.direct)
	})
}

func TestCutPromote(t *testing.T) {
	eachCut(t, func(t *testing.T, l lossy, ran bool) {
		job := newJob()
		job.RunAt = time.Now().Add(100 * time.Millisecond)
		l.ok(l.direct.Enqueue(t.Context(), job))
		time.Sleep(time.Until(job.RunAt) + 50*time.Millisecond)
		promote := func() error { _, _, err := l.store.Promote(t.Context(), 1); return err }
		l.lost(l.during("EVALSHA", ran, promote))
		l.ok(promote())
		l.claim(l.direct)
	})
}

func TestCutPromoteBeforeTheNextTime(t *testing.T) {
	eachCut(t, func(t *testing.T, l lossy, ran bool) {
		job := newJob()
		job.RunAt = time.Now().Add(time.Hour)
		l.ok(l.direct.Enqueue(t.Context(), job))
		l.ok(l.during("ZRANGE", ran, func() error {
			_, next, err := l.store.Promote(t.Context(), 1)
			if early := job.RunAt.Sub(next); early > 0 || early <= -time.Millisecond {
				t.Errorf("the next job is due at %v, want %v", next, job.RunAt)
			}
			return err
		}))
	})
}

func TestCutConfirm(t *testing.T) {
	eachCut(t, func(t *testing.T, l lossy, ran bool) {
		l.add(l.direct)
		lost := l.claim(l.direct)
		l.ok(l.direct.Complete(t.Context(), lost, nil))
		l.add(l.direct)
		held := l.claim(l.direct)
		l.ok(l.during("EVALSHA", ran, func() error {
			ids, err := l.store.Confirm(t.Context(), []exyron.Claim{lost, held})
			if len(ids) != 1 || ids[0] != lost.Job.ID {
				t.Errorf("Confirm returned %q, want %q", ids, lost.Job.ID)
			}
			return err
		}))
	})
}

// Confirm and Release read the queues of their jobs before the script runs. That is a read, so it
// is made again when its answer is lost, and the call goes on.
func TestCutReadOfQueues(t *testing.T) {
	eachCut(t, func(t *testing.T, l lossy, ran bool) {
		l.add(l.direct)
		held := []exyron.Claim{l.claim(l.direct)}
		l.ok(l.during("HGET", ran, func() error {
			lost, err := l.store.Confirm(t.Context(), held)
			if len(lost) != 0 {
				t.Errorf("Confirm returned %q, want none lost", lost)
			}
			return err
		}))
		l.ok(l.during("HGET", ran, func() error {
			released, err := l.store.Release(t.Context(), held, true)
			if len(released) != 1 {
				t.Errorf("Release returned %q, want the one job", released)
			}
			return err
		}))
		if got := l.claim(l.direct).Job.Attempt; got != 2 {
			t.Errorf("the job is in attempt %d, want 2", got)
		}
	})
}

func TestCutPause(t *testing.T) {
	eachCut(t, func(t *testing.T, l lossy, ran bool) {
		ctx := t.Context()
		pause := func() (bool, error) { return l.store.Pause(ctx, "work") }
		l.lost(l.during("SADD", ran, func() error { _, err := pause(); return err }))
		if changed, err := pause(); err != nil || changed == ran {
			t.Errorf("the second Pause returned %t, %v", changed, err)
		}
		l.ok(l.during("SISMEMBER", ran, func() error {
			paused, err := l.store.Paused(ctx, "work")
			if !paused {
				t.Error("the queue is not paused")
			}
			return err
		}))
		resume := func() (bool, error) { return l.store.Resume(ctx, "work") }
		l.lost(l.during("SREM", ran, func() error { _, err := resume(); return err }))
		if changed, err := resume(); err != nil || changed == ran {
			t.Errorf("the second Resume returned %t, %v", changed, err)
		}
	})
}

func TestCutJob(t *testing.T) {
	eachCut(t, func(t *testing.T, l lossy, ran bool) {
		job := l.add(l.direct)
		l.ok(l.during("HGETALL", ran, func() error {
			got, err := l.store.Job(t.Context(), job.ID)
			if err == nil && got.ID != job.ID {
				t.Errorf("Job returned %q", got.ID)
			}
			return err
		}))
	})
}
