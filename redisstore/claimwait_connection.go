package redisstore

import (
	"context"
	"crypto/tls"
	"net"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/redis/rueidis"
)

// How long Redis blocks the connection at most. Usually a wait is ended before. A server that does
// not allow that gets the short time.
const (
	longBlock  = 5 * time.Second
	shortBlock = time.Second
)

// What line.id is when it is not the id of the connection.
const (
	unknown = 0  // The connection is new.
	refused = -1 // The server does not tell the id, or does not let it be used.
)

// line is the connection on which calls of ClaimWait wait, one at a time. It is made for the first
// one. The connection for all other calls cannot be used, because Redis answers nothing on a
// connection that it blocks.
type line struct {
	option rueidis.ClientOption
	id     atomic.Int64
	turn   chan struct{}  // holds a value while somebody uses client
	client rueidis.Client // nil before the first use
}

// newLine takes the options of the connection for all other calls.
func newLine(option rueidis.ClientOption) *line {
	l := &line{option: option, turn: make(chan struct{}, 1)}
	next := option.DialCtxFn
	l.option.DialCtxFn = func(ctx context.Context, address string, dialer *net.Dialer, config *tls.Config) (net.Conn, error) {
		l.id.Store(unknown)
		return next(ctx, address, dialer, config)
	}
	// Only ids go over it, and one command at a time, so it needs next to no memory. The driver then
	// reads the answer in the goroutine of the caller and starts none of its own.
	l.option.AlwaysPipelining = false
	l.option.ReadBufferEachConn, l.option.WriteBufferEachConn = 4<<10, 1<<10
	l.option.RingScaleEachConn = 2
	// A connection without an answer for so long is lost.
	l.option.ConnWriteTimeout = longBlock + grace
	// The driver sends no PING of its own then, but the system still looks after the connection.
	l.option.Dialer.KeepAlive = -1
	l.option.Dialer.KeepAliveConfig.Enable = true
	return l
}

// pop waits until it can move the id at the end of one list to the other, and returns the reply of
// the driver with it, or with nil if there was none in time or if ended is closed before it asks.
// ctx must not end: the driver would drop the reply, and the id with it. The caller must have the
// turn.
func (l *line) pop(ctx context.Context, from, to string, ended <-chan struct{}) rueidis.RedisResult {
	if l.client == nil {
		client, err := rueidis.NewClient(l.option) // It connects at once.
		if client != nil {
			l.client = client
		}
		if err != nil {
			return rueidis.NewErrorResult(err)
		}
	}
	if l.id.Load() == unknown {
		if err := l.identify(ctx); err != nil {
			return rueidis.NewErrorResult(err)
		}
	}
	select {
	case <-ended:
		return rueidis.NewErrorResult(rueidis.Nil)
	default:
	}
	block := longBlock
	if l.id.Load() == refused {
		block = shortBlock
	}
	// Redis 6.0 does not know the newer BLMOVE.
	return l.do(ctx, "BRPOPLPUSH", from, to, strconv.Itoa(int(block/time.Second)))
}

// identify finds out the id of the connection, and whether CLIENT UNBLOCK may be used with it. It
// returns an error only if there was no answer.
func (l *line) identify(ctx context.Context) error {
	reply := l.do(ctx, "CLIENT", "ID")
	id, err := reply.AsInt64()
	if err == nil {
		reply = l.do(ctx, "CLIENT", "UNBLOCK", strconv.FormatInt(id, 10)) // Nothing is blocked now.
		err = reply.Error()
	}
	if lost := reply.NonRedisError(); lost != nil {
		return lost
	}
	if err != nil {
		id = refused
	}
	l.id.Store(id)
	return nil
}

// do sends a command. The driver must not know that one blocks, or it would open another connection.
func (l *line) do(ctx context.Context, command ...string) rueidis.RedisResult {
	return l.client.Do(ctx, l.client.B().Arbitrary(command...).Build())
}

func (l *line) close() {
	if l.client != nil {
		l.client.Close()
	}
}
