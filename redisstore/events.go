package redisstore

import (
	"context"
	"encoding/json"
	"sync"

	"github.com/redis/rueidis"
)

// events hears from Redis that jobs have ended. How Redis tells that is known only here, see "Redis
// events" in spec/FORMAT.md.
//
// What it hears is a hint to look at a job, and nothing more. It misses what happens while the
// connection is lost, and hears nothing if Redis does not allow it to listen. So its user has to look
// at the jobs now and then in any case.
//
// It uses one connection for all queues, made for the first one, and a goroutine for each queue.
type events struct {
	option rueidis.ClientOption
	prefix string          // of all keys
	ctx    context.Context // ends with close
	cancel func()
	spawn  func(func()) bool
	// ended is called for each job that has ended. heard is called when a queue is heard from now on:
	// what ended there before may have been missed. Neither may wait for anything.
	ended func(id string)
	heard func()

	connecting sync.Mutex     // guards client, and is held while the connection is made
	client     rueidis.Client // nil before the first use

	mu     sync.Mutex
	queues map[string]*listener
}

// listener is the goroutine that listens to one queue.
type listener struct {
	stop func()
	gone bool // It has ended by itself: the connection was lost, or Redis refused.
}

// newEvents takes the options of the connection for all calls. ctx ends the events like close.
func newEvents(ctx context.Context, option rueidis.ClientOption, prefix string) *events {
	// Next to no commands go over the connection, and the messages are short.
	option.ReadBufferEachConn, option.WriteBufferEachConn = 4<<10, 1<<10
	option.RingScaleEachConn = 4
	ctx, cancel := context.WithCancel(ctx)
	return &events{option: option, prefix: prefix, ctx: ctx, cancel: cancel, queues: map[string]*listener{}}
}

// listen begins to listen to a queue, unless it has begun before. If that came to nothing, the
// next call of keep tries again, and not this one, which can be called often.
func (e *events) listen(queue string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.queues[queue] == nil {
		e.start(queue)
	}
}

// keep listens to these queues and to no others.
func (e *events) keep(queues map[string]bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	for queue, l := range e.queues {
		if l.gone || !queues[queue] {
			l.stop()
			delete(e.queues, queue)
		}
	}
	for queue := range queues {
		if e.queues[queue] == nil {
			e.start(queue)
		}
	}
}

// start starts a goroutine for a queue that has none. The caller must hold mu.
func (e *events) start(queue string) {
	ctx, stop := context.WithCancel(e.ctx)
	l := &listener{stop: stop}
	e.queues[queue] = l
	e.spawn(func() {
		defer stop()
		e.follow(ctx, queue)
		e.mu.Lock()
		defer e.mu.Unlock()
		l.gone = true
	})
}

// follow passes on what it hears about a queue until ctx ends, the connection is lost, or Redis
// refuses. Its errors do not matter: whatever they are, nothing is heard.
func (e *events) follow(ctx context.Context, queue string) {
	client := e.connect()
	if client == nil {
		return
	}
	channel := e.prefix + queue + ":events"
	told := rueidis.WithOnSubscriptionHook(ctx, func(s rueidis.PubSubSubscription) {
		if s.Kind == "subscribe" {
			e.heard()
		}
	})
	_ = client.Receive(told, client.B().Subscribe().Channel(channel).Build(), func(m rueidis.PubSubMessage) {
		var event struct {
			JobID string `json:"jobId"`
		}
		if json.Unmarshal([]byte(m.Message), &event) == nil {
			e.ended(event.JobID)
		}
	})
	if ctx.Err() != nil && e.ctx.Err() == nil {
		// The driver leaves the subscription as it is. If another goroutine has begun to listen to this
		// queue just now, it can end with it, and keep starts it again.
		client.Do(e.ctx, client.B().Unsubscribe().Channel(channel).Build()) //nolint:contextcheck // ctx is over
	}
}

// connect returns the connection, or nil after close. If it was lost, the driver makes a new one for
// the next command.
func (e *events) connect() rueidis.Client {
	e.connecting.Lock()
	defer e.connecting.Unlock()
	if e.client == nil && e.ctx.Err() == nil {
		// It connects at once. If that fails, there is a client all the same, which tries again.
		e.client, _ = rueidis.NewClient(e.option)
	}
	return e.client
}

// close ends the connection and all goroutines. It can take as long as making a connection.
func (e *events) close() {
	e.cancel()
	e.connecting.Lock()
	defer e.connecting.Unlock()
	if e.client != nil {
		e.client.Close()
	}
}
