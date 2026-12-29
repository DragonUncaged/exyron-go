package main

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/redis/rueidis"

	exyron "github.com/DragonUncaged/exyron-go"
	"github.com/DragonUncaged/exyron-go/bench/internal/work"
	"github.com/DragonUncaged/exyron-go/redisstore"
)

const (
	pollEvery = 2 * time.Millisecond
	stuck     = 20 * time.Second // without the end of a single job
)

// area is the part of Redis that one run uses, with a key prefix of its own.
type area struct {
	redis  rueidis.Client
	prefix string
	store  *redisstore.Store // through which jobs are added, for both versions
	// asked counts the commands that ended and usage have sent. Redis reads each of them by itself, so
	// they can be taken out of what it counts.
	asked int64
}

func (b *bench) newArea(ctx context.Context) (*area, error) {
	prefix := "bench-" + rand.Text()
	store, err := redisstore.Open(ctx, b.address, redisstore.KeyPrefix(prefix))
	if err != nil {
		return nil, err
	}
	return &area{redis: b.redis, prefix: prefix, store: store}, nil
}

// close removes the keys of the area and adds what went wrong to err.
func (a *area) close(ctx context.Context, err *error) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), closeLimit)
	defer cancel()
	*err = errors.Join(*err, a.store.Close(), a.clean(ctx)) // The store would write its format marker again.
}

func (a *area) clean(ctx context.Context) error {
	for cursor := uint64(0); ; {
		entry, err := a.redis.Do(ctx, a.redis.B().Scan().Cursor(cursor).Match(a.prefix+":*").Count(1000).Build()).AsScanEntry()
		if err != nil {
			return fmt.Errorf("find the keys of the run: %w", err)
		}
		if len(entry.Elements) > 0 {
			// Not UNLINK, whose work would go on in the background during the next run.
			if err := a.redis.Do(ctx, a.redis.B().Del().Key(entry.Elements...).Build()).Error(); err != nil {
				return fmt.Errorf("remove the keys of the run: %w", err)
			}
		}
		if cursor = entry.Cursor; cursor == 0 {
			return nil
		}
	}
}

// fill adds n jobs and returns their ids.
func (a *area) fill(ctx context.Context, n int) ([]string, error) {
	const together = 5000
	ids := make([]string, 0, n)
	for len(ids) < n {
		jobs := make([]*exyron.Job, min(together, n-len(ids)))
		for i := range jobs {
			job, err := newJob(0)
			if err != nil {
				return nil, err
			}
			jobs[i] = job
			ids = append(ids, job.ID)
		}
		if err := a.store.Enqueue(ctx, jobs...); err != nil {
			return nil, err
		}
	}
	return ids, nil
}

// sample says how many jobs have ended at a time.
type sample struct {
	at    time.Time
	ended int64
}

// ended returns how many jobs have ended so far. Each script that ends a job adds an entry to a
// stream, whichever version runs it, and Redis counts them. So looking costs the worker nothing.
func (a *area) ended(ctx context.Context) (int64, error) {
	stream := a.prefix + ":" + work.Name + ":events:stream"
	a.asked++
	info, err := a.redis.Do(ctx, a.redis.B().Arbitrary("XINFO", "STREAM").Keys(stream).Build()).AsMap()
	if refusal, ok := rueidis.IsRedisErr(err); ok && strings.Contains(refusal.Error(), "no such key") {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("count the ended jobs: %w", err)
	}
	count, found := info["entries-added"]
	if !found {
		return 0, errors.New("this Redis does not count the entries of a stream; 7.0 or later is needed")
	}
	return count.AsInt64()
}

// until waits until n jobs have ended.
func (a *area) until(ctx context.Context, n int) (sample, error) {
	last := sample{at: time.Now()}
	for {
		count, err := a.ended(ctx)
		if err != nil {
			return last, err
		}
		now := time.Now()
		if count >= int64(n) {
			return sample{now, count}, nil
		}
		if count > last.ended {
			last = sample{now, count}
		} else if now.Sub(last.at) > stuck {
			return last, fmt.Errorf("no job ended for %v, after %d of %d", stuck, count, n)
		}
		time.Sleep(pollEvery)
	}
}

// usage is what was spent up to a moment.
type usage struct {
	at         time.Time
	ended      int64
	workers    time.Duration // processor time
	redis      float64       // processor time in seconds
	scripts    int64         // calls
	scriptTime int64         // microseconds that Redis spent inside the scripts
	loop       loop
	asked      int64         // commands of this program, see area
	busy       map[int]int64 // hundredths of a second for which each core of the machine was busy
}

func (a *area) usage(ctx context.Context, g *group) (u usage, err error) {
	if u.ended, err = a.ended(ctx); err != nil {
		return u, err
	}
	if u.workers, err = g.processorTime(); err != nil {
		return u, err
	}
	a.asked++
	info, err := a.redis.Do(ctx, a.redis.B().Info().Section("cpu", "commandstats", "stats").Build()).ToString()
	if err != nil {
		return u, err
	}
	u.at, u.asked = time.Now(), a.asked
	if u.busy, err = busyTime(); err != nil {
		return u, err
	}
	if u.redis, u.scripts, u.scriptTime, err = parseUsage(info); err != nil {
		return u, err
	}
	u.loop, err = parseLoop(info)
	return u, err
}

// loop is what Redis counts about the loop in which it waits for its connections, reads the commands
// that have come, runs them and writes the answers.
type loop struct {
	cycles  int64
	awake   int64 // microseconds from the end of a wait to the start of the next one
	reads   int64 // from a connection, each with all the commands that had come
	writes  int64 // to a connection
	in, out int64 // bytes
}

// parseLoop reads what INFO says about the loop.
func parseLoop(info string) (l loop, err error) {
	for name, to := range map[string]*int64{
		"eventloop_cycles":       &l.cycles,
		"eventloop_duration_sum": &l.awake,
		"total_reads_processed":  &l.reads,
		"total_writes_processed": &l.writes,
		"total_net_input_bytes":  &l.in,
		"total_net_output_bytes": &l.out,
	} {
		if *to, err = strconv.ParseInt(valueOf(info, name), 10, 64); err != nil {
			return l, fmt.Errorf("the server does not tell its %s; Redis 7.0 or later is needed: %w", name, err)
		}
	}
	return l, nil
}

// Stored is what a queue and one of its jobs look like in Redis at a moment while a worker is busy.
// The two versions run the same scripts, which cost more or less with what they find.
type Stored struct {
	Active      int64  `json:"active"` // jobs that are handed out
	Ready       int64  `json:"ready"`  // jobs that wait
	ActiveAs    string `json:"activeAs"`
	ReadyAs     string `json:"readyAs"`
	JobAs       string `json:"jobAs"`  // how Redis keeps the job that was handed out first
	Fields      int    `json:"fields"` // of that job
	Bytes       int    `json:"bytes"`  // of their names and values
	Subscribers int64  `json:"subscribers"`
}

// look reads what is stored. It asks a few questions once, which is nothing beside the jobs of a run.
func (a *area) look(ctx context.Context) (*Stored, error) {
	q := a.prefix + ":" + work.Name
	b := a.redis.B()
	replies := a.redis.DoMulti(ctx,
		b.Zcard().Key(q+":active").Build(),
		b.Llen().Key(q+":ready").Build(),
		b.ObjectEncoding().Key(q+":active").Build(),
		b.ObjectEncoding().Key(q+":ready").Build(),
		b.Arbitrary("ZRANGE").Keys(q+":active").Args("0", "0").Build(),
		b.PubsubNumsub().Channel(q+":events").Build(),
	)
	s := &Stored{}
	var err error
	if s.Active, err = replies[0].AsInt64(); err != nil {
		return nil, fmt.Errorf("look at the queue: %w", err)
	}
	if s.Ready, err = replies[1].AsInt64(); err != nil {
		return nil, fmt.Errorf("look at the queue: %w", err)
	}
	if s.ActiveAs, err = textOf(replies[2]); err != nil {
		return nil, fmt.Errorf("look at the queue: %w", err)
	}
	if s.ReadyAs, err = textOf(replies[3]); err != nil {
		return nil, fmt.Errorf("look at the queue: %w", err)
	}
	first, err := replies[4].AsStrSlice()
	if err != nil {
		return nil, fmt.Errorf("look at the queue: %w", err)
	}
	listeners, err := replies[5].ToArray()
	if err == nil && len(listeners) != 2 {
		err = fmt.Errorf("there are %d answers about the subscribers of one channel", len(listeners))
	}
	if err != nil {
		return nil, fmt.Errorf("look at the queue: %w", err)
	}
	if s.Subscribers, err = listeners[1].AsInt64(); err != nil {
		return nil, fmt.Errorf("look at the queue: %w", err)
	}
	if len(first) == 0 {
		return s, nil // No job is handed out at this moment.
	}
	job := a.prefix + ":job:" + first[0]
	replies = a.redis.DoMulti(ctx, b.ObjectEncoding().Key(job).Build(), b.Hgetall().Key(job).Build())
	if s.JobAs, err = textOf(replies[0]); err != nil {
		return nil, fmt.Errorf("look at a job: %w", err)
	}
	fields, err := replies[1].AsStrMap()
	if err != nil {
		return nil, fmt.Errorf("look at a job: %w", err)
	}
	s.Fields = len(fields)
	for name, value := range fields {
		s.Bytes += len(name) + len(value)
	}
	return s, nil
}

// textOf returns a reply that is a text, and nothing where Redis has nothing to say.
func textOf(reply rueidis.RedisResult) (string, error) {
	text, err := reply.ToString()
	if rueidis.IsRedisNil(err) {
		return "", nil
	}
	return text, err
}

// String returns a part of a line for the log.
func (s Stored) String() string {
	return fmt.Sprintf("%d jobs handed out (%s) and %d waiting (%s), a job with %d fields of %d bytes (%s), %d subscribers",
		s.Active, s.ActiveAs, s.Ready, s.ReadyAs, s.Fields, s.Bytes, s.JobAs, s.Subscribers)
}

// parseUsage reads the processor time of Redis in seconds, how many scripts it has run, and for how
// many microseconds. Redis takes that time from the start of a script to its end, so reading a call
// from the connection and writing the answer to it are not part of it.
func parseUsage(info string) (seconds float64, scripts, scriptTime int64, err error) {
	for _, name := range []string{"used_cpu_user", "used_cpu_sys"} {
		part, err := strconv.ParseFloat(valueOf(info, name), 64)
		if err != nil {
			return 0, 0, 0, fmt.Errorf("the server does not tell its %s: %w", name, err)
		}
		seconds += part
	}
	// The line looks like this: cmdstat_evalsha:calls=12,usec=345,usec_per_call=28.75
	missing := map[string]*int64{"calls": &scripts, "usec": &scriptTime}
	for part := range strings.SplitSeq(valueOf(info, "cmdstat_evalsha"), ",") {
		name, value, _ := strings.Cut(part, "=")
		to := missing[name]
		if to == nil {
			continue
		}
		if *to, err = strconv.ParseInt(value, 10, 64); err != nil {
			return 0, 0, 0, fmt.Errorf("the server does not tell the %s of its scripts: %w", name, err)
		}
		delete(missing, name)
	}
	if len(missing) > 0 {
		return 0, 0, 0, errors.New("the server does not tell how many scripts it has run, and for how long")
	}
	return seconds, scripts, scriptTime, nil
}

// check returns an error unless each job was completed in its first run, with this result, and
// nothing else happened.
func (a *area) check(ctx context.Context, ids []string, result string, ran int64) error {
	if ran != int64(len(ids)) {
		return fmt.Errorf("the handler was called %d times for %d jobs", ran, len(ids))
	}
	ended, err := a.ended(ctx)
	if err != nil {
		return err
	}
	if ended != int64(len(ids)) {
		return fmt.Errorf("%d of %d jobs ended", ended, len(ids))
	}
	left := []string{a.prefix + ":scheduled"}
	for _, index := range []string{"ready", "priority", "processing", "active", "dead"} {
		left = append(left, a.prefix+":"+work.Name+":"+index)
	}
	// Redis removes a list or a set with its last entry.
	n, err := a.redis.Do(ctx, a.redis.B().Exists().Key(left...).Build()).AsInt64()
	if err != nil {
		return err
	}
	if n != 0 {
		return fmt.Errorf("%d of the keys %q still have entries", n, left)
	}
	want := []string{"completed", "1", result}
	for part := range slices.Chunk(ids, 1000) {
		commands := make([]rueidis.Completed, len(part))
		for i, id := range part {
			commands[i] = a.redis.B().Hmget().Key(a.prefix+":job:"+id).Field("status", "attempt", "result").Build()
		}
		for i, reply := range a.redis.DoMulti(ctx, commands...) {
			got, err := reply.AsStrSlice()
			if err != nil {
				return err
			}
			if !slices.Equal(got, want) {
				return fmt.Errorf("the job %s has the status, the attempt and the result %q, want %q", part[i], got, want)
			}
		}
	}
	return nil
}
