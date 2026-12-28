package redisstore

import (
	"bytes"
	"io"
	"net"
	"net/url"
	"sync"
	"sync/atomic"
	"testing"
)

// proxy is a way to the server that can break.
type proxy struct {
	url    string
	target string
	silent atomic.Bool // accepts connections, and passes nothing on
	away   atomic.Bool // closes connections at once
	opened atomic.Int64

	mu    sync.Mutex
	conns map[net.Conn]struct{}
	// The connection that sends this command is cut, either before the server gets it or, with
	// ran, once the server has answered. It happens once.
	command string
	ran     bool
	cuts    int
	// The connection that sends this command waits until release is closed.
	held    string
	arrived chan struct{}
	release chan struct{}
}

func newProxy(t *testing.T, address string) *proxy {
	t.Helper()
	u, err := url.Parse(address)
	if err != nil {
		t.Fatal("the address of the server is not a URL")
	}
	listener := listen(t)
	p := &proxy{target: u.Host, conns: map[net.Conn]struct{}{}}
	u.Host = listener.Addr().String()
	p.url = u.String()

	var running sync.WaitGroup
	running.Go(func() {
		for {
			client, err := listener.Accept()
			if err != nil {
				return
			}
			running.Go(func() { p.serve(t, client) })
		}
	})
	t.Cleanup(func() {
		_ = listener.Close()
		p.drop()
		running.Wait()
	})
	return p
}

func listen(t *testing.T) net.Listener {
	t.Helper()
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	return listener
}

// serve passes on what comes from a client and from the server, until one of them ends.
func (p *proxy) serve(t *testing.T, client net.Conn) {
	defer p.track(client)()
	p.opened.Add(1)
	if p.away.Load() {
		return
	}
	if p.silent.Load() {
		_, _ = io.Copy(io.Discard, client) // until the client gives up
		return
	}
	server, err := (&net.Dialer{}).DialContext(t.Context(), "tcp", p.target)
	if err != nil {
		return
	}
	defer p.track(server)()

	var losing atomic.Bool // the next answer
	var answers sync.WaitGroup
	defer answers.Wait()
	answers.Go(func() {
		defer func() { _ = client.Close() }()
		pass(server, client, func([]byte) bool { return !losing.Load() })
	})
	defer func() { _ = server.Close() }()
	pass(client, server, func(data []byte) bool {
		p.wait(data)
		cut, ran := p.meets(data)
		if cut && ran {
			losing.Store(true)
		}
		return !cut || ran
	})
}

// pass copies data for as long as may allows it.
func pass(from, to net.Conn, may func([]byte) bool) {
	buffer := make([]byte, 64<<10)
	for {
		n, err := from.Read(buffer)
		if err != nil || !may(buffer[:n]) {
			return
		}
		if _, err := to.Write(buffer[:n]); err != nil {
			return
		}
	}
}

// track keeps a connection for drop. The function that it returns closes it.
func (p *proxy) track(conn net.Conn) func() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.conns[conn] = struct{}{}
	return func() {
		_ = conn.Close()
		p.mu.Lock()
		defer p.mu.Unlock()
		delete(p.conns, conn)
	}
}

// drop closes all connections.
func (p *proxy) drop() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for conn := range p.conns {
		_ = conn.Close()
	}
}

// cut arranges for the connection to be cut at the next command with this name.
func (p *proxy) cut(command string, ran bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.command, p.ran, p.cuts = command, ran, 0
}

// hold arranges for the next command with this name to wait until release is called. arrived is
// closed when it waits.
func (p *proxy) hold(command string) (arrived <-chan struct{}, release func()) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.held, p.arrived, p.release = command, make(chan struct{}), make(chan struct{})
	return p.arrived, sync.OnceFunc(func() { close(p.release) })
}

func (p *proxy) wait(data []byte) {
	p.mu.Lock()
	waits := contains(data, p.held)
	if waits {
		p.held = ""
		close(p.arrived)
	}
	p.mu.Unlock()
	if waits {
		<-p.release
	}
}

// contains reports whether a command with this name is in what a client sent.
func contains(data []byte, command string) bool {
	return command != "" && bytes.Contains(data, []byte("\r\n"+command+"\r\n"))
}

func (p *proxy) meets(data []byte) (cut, ran bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !contains(data, p.command) {
		return false, false
	}
	p.command = ""
	p.cuts++
	return true, p.ran
}

func (p *proxy) wasCut() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.cuts == 1
}
