package redisstore

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"slices"
	"strconv"
	"strings"

	"github.com/redis/rueidis"
)

// bufferSize is for what is read and written at once. The driver would take 512 KiB for each.
const bufferSize = 64 << 10

// parseURL returns the options of the driver for a URL.
func parseURL(url string) (rueidis.ClientOption, error) {
	option, err := rueidis.ParseURL(url)
	// A character that is not escaped can end the host early, and then the password is taken
	// for a port or a path.
	misread := option.Username == "" && option.Password == "" && strings.Contains(url, "@")
	if err != nil || misread {
		// The cause is left out because it quotes the URL, and so the password.
		return option, errors.New("redisstore: the URL cannot be read; it has the form " +
			"redis://user:password@host:port/database, with special characters in the password escaped")
	}
	if len(option.InitAddress) != 1 || option.Sentinel.MasterSet != "" {
		return option, errors.New("redisstore: the URL names more than one server or a sentinel, which is not supported")
	}

	// After a lost connection the driver would send some commands again by itself, without saying
	// so. Whoever sends one again has to know it, see Store.askAgain.
	option.DisableRetry = true
	// One server. Without this the driver looks for a cluster first.
	option.ForceSingleClient = true
	// One connection. Otherwise the driver makes up to four, and chooses one by the key.
	option.PipelineMultiplex = -1
	// Otherwise a call without company uses the connection directly, and closes it for all others
	// when its context ends.
	option.AlwaysPipelining = true
	// When several calls are under way, the driver lets the others add their commands before it
	// writes, so that more of them reach Redis together. A call that is alone does not wait.
	option.YieldBeforeFlush = true
	option.DisableCache = true // Nothing here reads a key often enough.
	option.RingScaleEachConn = ringScale
	option.ReadBufferEachConn, option.WriteBufferEachConn = bufferSize, bufferSize
	if option.DialCtxFn == nil { // It is set for a Unix socket.
		option.DialCtxFn = dial
	}
	return option, nil
}

type dialFunc = func(context.Context, string, *net.Dialer, *tls.Config) (net.Conn, error)

func dial(ctx context.Context, address string, dialer *net.Dialer, config *tls.Config) (net.Conn, error) {
	if config == nil {
		return dialer.DialContext(ctx, "tcp", address)
	}
	return (&tls.Dialer{NetDialer: dialer, Config: config}).DialContext(ctx, "tcp", address)
}

// endWith returns a function that connects as next does, for connections that end with life. The
// context of the call that needs the connection does not matter: others wait for the same one.
func endWith(life context.Context, next dialFunc) dialFunc {
	return func(_ context.Context, address string, dialer *net.Dialer, config *tls.Config) (net.Conn, error) {
		conn, err := next(life, address, dialer, config)
		if err != nil {
			return nil, err
		}
		detach := context.AfterFunc(life, func() { _ = conn.Close() })
		return &connection{Conn: conn, detach: detach}, nil
	}
}

// connection is a connection that also ends with a context.
type connection struct {
	net.Conn
	detach func() bool // from that context, which would keep the connection in memory
}

func (c *connection) Close() error {
	c.detach()
	return c.Conn.Close()
}

// checkServer returns why the server cannot be used, if there is a reason. info is what it says
// about itself.
func checkServer(info string) error {
	var version, mode string
	for line := range strings.Lines(info) {
		name, value, _ := strings.Cut(strings.TrimSpace(line), ":")
		switch name {
		case "redis_version":
			version = value
		case "redis_mode":
			mode = value
		}
	}
	if mode == "cluster" {
		return errors.New("the server is part of a Redis Cluster, which is not supported: " +
			"the scripts use keys that a cluster keeps on different servers")
	}
	var numbers []int
	for part := range strings.SplitSeq(version, ".") {
		n, err := strconv.Atoi(part)
		if err != nil {
			return fmt.Errorf("the server does not say which version of Redis it is (%q); 6.0.6 or later is needed", version)
		}
		numbers = append(numbers, n)
	}
	if slices.Compare(numbers, []int{6, 0, 6}) < 0 {
		return fmt.Errorf("the server is Redis %s, which is too old; 6.0.6 or later is needed", version)
	}
	return nil
}
