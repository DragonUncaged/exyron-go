// Package redisstore keeps jobs in Redis, in the storage format that spec/FORMAT.md describes.
// Programs that use the same Redis and the same key prefix share their queues, whether they are
// written in Go or use the Node version of Exyron.
//
// It needs Redis 6.0.6 or later. Redis Cluster is not supported.
package redisstore

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/redis/rueidis"

	exyron "github.com/DragonUncaged/exyron-go"
)

var (
	_ exyron.Storage         = (*Store)(nil)
	_ exyron.Pauser          = (*Store)(nil)
	_ exyron.Waiter          = (*Store)(nil)
	_ exyron.JobWaiter       = (*Store)(nil)
	_ exyron.CompleteClaimer = (*Store)(nil)
)

// Store is an [exyron.Storage] in Redis. It is also an [exyron.Pauser], an [exyron.Waiter], an
// [exyron.CompleteClaimer] and an [exyron.JobWaiter]. Make one with [Open].
//
// It uses one connection for all calls, and a second one on which ClaimWait waits, made for the first
// job that is waited for. While JobWait is used, and for a second or two after that, a third one tells
// it which jobs have ended. The store makes a new one when a connection is lost. When a connection
// is lost during a call, nobody can tell whether Redis ran it. Enqueue, Complete, Fail, Confirm,
// Job and Paused then try once more, and find out whether the first try worked. So does
// CompleteAndClaim, but only to complete the job: it returns no next one then. The other methods
// return the error, because the answer to a second try could be wrong.
//
// Jobs leave a queue in the order in which they arrived, whatever their CreatedAt. When Enqueue
// is given an id that is taken, it still adds the other jobs of the call, unless the id comes
// twice in that call: then it adds none.
type Store struct {
	client   rueidis.Client
	password string // must not show up in an error
	scripts  scripts
	prefix   string          // of all keys
	life     context.Context // of the connections, and of the goroutines that go on between calls
	end      func()          // ends life
	listed   sync.Map        // names of queues that a call of scheduleJob has registered
	gate     *gate           // for the calls of client
	line     *line           // for ClaimWait
	ends     ends            // for JobWait
	mu       sync.Mutex      // guards what follows, and the start of a goroutine in running
	closed   bool            // no more calls
	gone     bool            // no more goroutines either
	mismatch error           // set once the store holds another major version of the format
	waits    map[*wait]struct{}
	looking  bool           // There is a goroutine that looks for jobs for the waits.
	waiting  sync.WaitGroup // for the waits to end, and to hand back what they got
	running  sync.WaitGroup
}

// Option changes how [Open] opens a store.
type Option func(*settings)

type settings struct {
	prefix      string
	formatEvery time.Duration
	endsEvery   time.Duration
}

// KeyPrefix sets what the names of all keys start with. A colon is added to it. The default is
// "exyron". Programs that share queues need the same one.
func KeyPrefix(prefix string) Option {
	return func(s *settings) { s.prefix = prefix }
}

// Open connects to Redis and returns a store. Close it at the end.
//
// The URL has the form redis://user:password@host:port/database, or rediss:// for TLS, where all
// but the host may be left out. Special characters in the password have to be escaped, see
// [net/url.UserPassword]. No error contains the password.
//
// It returns an [exyron.ErrFormatMismatch] if the store holds another major version of the
// storage format, and an error if the server is older than Redis 6.0.6 or part of a cluster. It
// has written nothing then. The context is for opening only: when it ends later, the store
// stays open.
func Open(ctx context.Context, url string, options ...Option) (*Store, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	config := settings{prefix: "exyron", formatEvery: formatEvery, endsEvery: endsEvery}
	for _, option := range options {
		option(&config)
	}
	driver, err := parseURL(url)
	if err != nil {
		return nil, err
	}
	scripts, err := loadScripts()
	if err != nil {
		return nil, err
	}

	life, end := context.WithCancel(context.WithoutCancel(ctx))
	// Until the store is open, it ends together with ctx.
	detach := context.AfterFunc(ctx, end)
	driver.DialCtxFn = endWith(life, driver.DialCtxFn)
	gate, gated := newGate(), driver
	gated.DialCtxFn = gate.dial(driver.DialCtxFn)
	client, err := rueidis.NewClient(gated) // It connects at once.
	if client == nil {
		end()
		return nil, fmt.Errorf("redisstore: %w", err)
	}
	s := &Store{
		client: client, password: driver.Password, scripts: scripts, prefix: config.prefix + ":",
		life: life, end: end, gate: gate, line: newLine(driver), waits: map[*wait]struct{}{},
		ends: ends{driver: driver, every: config.endsEvery, jobs: map[string]*awaited{}},
	}
	if err == nil {
		err = s.start(ctx)
	} else {
		err = s.visible(ctx, err)
	}
	if err != nil {
		_ = s.Close() // It never fails.
		return nil, fmt.Errorf("redisstore: open: %w", err)
	}
	if !detach() { // ctx ended just now, and life with it.
		_ = s.Close()
		return nil, ctx.Err()
	}
	s.spawn(func() { s.watchFormat(life, config.formatEvery) })
	return s, nil
}

// start checks whether this store can be used. It writes nothing before it knows.
func (s *Store) start(ctx context.Context) error {
	info, err := s.askAgain(ctx, func() rueidis.RedisResult {
		return s.client.Do(ctx, s.client.B().Info().Section("server").Build())
	}).ToString()
	if err != nil {
		return err
	}
	if err := checkServer(info); err != nil {
		return err
	}
	return s.checkFormat(ctx)
}

// Close implements [exyron.Storage]. No goroutine is left soon after it returns. If ClaimWait is
// getting a job just then, Close hands it back, and takes up to two seconds if Redis does not answer.
func (s *Store) Close() error {
	s.mu.Lock()
	closed := s.closed
	s.closed = true
	s.mu.Unlock()
	if closed {
		return nil
	}
	s.endWaits(func(string) bool { return true })
	left := make(chan struct{})
	go func() {
		s.waiting.Wait()
		close(left)
	}()
	select {
	case <-left:
	case <-time.After(grace):
	}
	s.mu.Lock()
	s.gone = true
	s.mu.Unlock()
	s.gate.close()
	s.end() // first, or the driver would wait for calls that are under way
	s.client.Close()
	s.gate.wait()
	s.running.Wait()
	s.line.close()
	return nil
}

// spawn runs f in a goroutine that Close waits for. It returns false once Close no longer waits for
// calls that are under way.
func (s *Store) spawn(f func()) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.gone {
		return false
	}
	s.running.Go(f)
	return true
}

func (s *Store) isClosed() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closed
}

// open returns why no call can be made at all, if there is a reason.
func (s *Store) open(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.isClosed() {
		return exyron.ErrStoreClosed
	}
	return nil
}

// usable is like open, for the calls that also need the right version of the format. Those that
// end a claim or confirm it do not.
func (s *Store) usable(ctx context.Context) error {
	if err := s.open(ctx); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.mismatch
}

// The names of the keys, see "Redis keys" in spec/FORMAT.md.

func (s *Store) jobPrefix() string              { return s.prefix + "job:" }
func (s *Store) jobKey(id string) string        { return s.jobPrefix() + id }
func (s *Store) ready(queue string) string      { return s.prefix + queue + ":ready" }
func (s *Store) priority(queue string) string   { return s.prefix + queue + ":priority" }
func (s *Store) seq(queue string) string        { return s.prefix + queue + ":seq" }
func (s *Store) active(queue string) string     { return s.prefix + queue + ":active" }
func (s *Store) processing(queue string) string { return s.prefix + queue + ":processing" }
func (s *Store) scheduled() string              { return s.prefix + "scheduled" }
func (s *Store) scheduledSeq() string           { return s.prefix + "scheduled-seq" }
func (s *Store) queues() string                 { return s.prefix + "queues" }
func (s *Store) paused() string                 { return s.prefix + "paused" }
func (s *Store) formatMarker() string           { return s.prefix + "format" }
