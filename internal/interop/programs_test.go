package interop

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"io"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/redis/rueidis"
)

const (
	nodeVariable    = "EXYRON_NODE_PROJECT"
	addressVariable = "EXYRON_REDIS_URL"

	// patience is how long to wait for something that has to happen soon.
	patience = 30 * time.Second
)

// language is one of the two versions of Exyron.
type language string

const (
	inGo   language = "Go"
	inNode language = "Node"
)

func languages() []language { return []language{inGo, inNode} }

func (l language) other() language {
	if l == inGo {
		return inNode
	}
	return inGo
}

// The commands and the lines that the programs print, see goprogram/main.go.

type command struct {
	Do    string    `json:"do"`
	Jobs  []newJob  `json:"jobs,omitempty"`
	InRow bool      `json:"inRow,omitempty"`
	IDs   []string  `json:"ids,omitempty"`
	Work  behaviour `json:"work"`
}

type newJob struct {
	Name     string          `json:"name"`
	Payload  json.RawMessage `json:"payload"`
	Priority int             `json:"priority,omitempty"`
	Delay    int             `json:"delay,omitempty"`
	Attempts int             `json:"attempts,omitempty"`
	Backoff  int             `json:"backoff,omitempty"`
	Timeout  int             `json:"timeout,omitempty"`
}

type behaviour struct {
	Slots int    `json:"slots,omitempty"`
	Wait  int    `json:"wait,omitempty"`
	Fail  string `json:"fail,omitempty"`
	Hang  bool   `json:"hang,omitempty"`
}

type message struct {
	Reply *reply `json:"reply"`
	Run   *run   `json:"run"`
	Queue string `json:"queue"`
}

type reply struct {
	Error  string   `json:"error"`
	IDs    []string `json:"ids"`
	Jobs   []job    `json:"jobs"`
	Paused bool     `json:"paused"`
}

// job is what a program read from the store. Result is nil if there is none, and null if that is
// the result.
type job struct {
	ID        string          `json:"id"`
	Status    string          `json:"status"`
	Attempt   int             `json:"attempt"`
	Result    json.RawMessage `json:"result"`
	Error     string          `json:"error"`
	Retryable bool            `json:"retryable"`
}

// run is one call of a handler.
type run struct {
	ID      string          `json:"id"`
	Attempt int             `json:"attempt"`
	Payload json.RawMessage `json:"payload"`
	at      time.Time
}

// setup is what all cases share.
type setup struct {
	url      string
	programs map[language][]string // how to start each
}

// prepare builds the Go program, and puts the Node program where it finds the packages it imports.
// It skips the test if there is no Node project to test with.
func prepare(t *testing.T) *setup {
	t.Helper()
	project := os.Getenv(nodeVariable)
	if project == "" {
		t.Skipf("skipped: %s is not set to the folder of the Node project", nodeVariable)
	}
	if !filepath.IsAbs(project) {
		t.Fatalf("%s is not an absolute path", nodeVariable)
	}
	address := server(t)
	dir := t.TempDir()

	program := filepath.Join(dir, "goprogram")
	build := exec.CommandContext(t.Context(), "go", "build", "-race", "-o", program, "./goprogram") //nolint:gosec // a path of our own
	if output, err := build.CombinedOutput(); err != nil {
		t.Fatalf("the Go program does not build: %v\n%s", err, output)
	}

	scope := filepath.Join(dir, "node_modules", "@exyron")
	if err := os.MkdirAll(scope, 0o750); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"core", "backend-redis"} {
		folder := filepath.Join(project, "packages", name)
		if _, err := os.Stat(filepath.Join(folder, "dist", "index.js")); err != nil { //nolint:gosec // The variable is there to name this folder.
			t.Fatalf("the Node package %s is not built: %v", name, err)
		}
		if err := os.Symlink(folder, filepath.Join(scope, name)); err != nil {
			t.Fatal(err)
		}
	}
	source, err := os.ReadFile("nodeprogram/main.mjs")
	if err != nil {
		t.Fatal(err)
	}
	script := filepath.Join(dir, "main.mjs")
	if err := os.WriteFile(script, source, 0o600); err != nil { //nolint:gosec // in a folder of the test
		t.Fatal(err)
	}
	return &setup{url: address, programs: map[language][]string{inGo: {program}, inNode: {"node", script}}}
}

// server returns the URL of the Redis to test with.
func server(t *testing.T) string {
	t.Helper()
	address := os.Getenv(addressVariable)
	if address == "" {
		t.Fatalf("%s is not set, for example to redis://localhost:6390", addressVariable)
	}
	u, err := url.Parse(address)
	if err != nil {
		t.Fatalf("%s is not a URL", addressVariable)
	}
	// A Redis on the usual port is likely to hold data that somebody needs.
	if port := u.Port(); port == "" || port == "6379" {
		t.Fatalf("%s names port 6379, where the tests do not run", addressVariable)
	}
	return address
}

// scene is one case, with a key prefix of its own.
type scene struct {
	*testing.T
	setup    *setup
	prefix   string
	redis    rueidis.Client
	programs []*program
	readers  map[language]*program
}

func newScene(t *testing.T, shared *setup) *scene {
	t.Helper()
	option, err := rueidis.ParseURL(shared.url)
	if err != nil {
		t.Fatal(err)
	}
	option.DisableCache = true
	client, err := rueidis.NewClient(option)
	if err != nil {
		t.Fatal(err)
	}
	s := &scene{T: t, setup: shared, prefix: "interop-" + rand.Text(), redis: client, readers: map[language]*program{}}
	t.Cleanup(func() { // after all programs have ended
		s.clean()
		client.Close()
		if t.Failed() {
			for _, p := range s.programs {
				t.Logf("%s printed:\n%s", p.title, p.text())
			}
		}
	})
	return s
}

// clean removes the keys of the case.
func (s *scene) clean() {
	ctx := context.WithoutCancel(s.Context())
	for cursor := uint64(0); ; {
		entry, err := s.redis.Do(ctx, s.redis.B().Scan().Cursor(cursor).Match(s.prefix+":*").Count(1000).Build()).AsScanEntry()
		if err != nil {
			s.Errorf("SCAN: %v", err)
			return
		}
		for _, key := range entry.Elements {
			if err := s.redis.Do(ctx, s.redis.B().Del().Key(key).Build()).Error(); err != nil {
				s.Errorf("DEL: %v", err)
			}
		}
		if cursor = entry.Cursor; cursor == 0 {
			return
		}
	}
}

// nothingLeft checks that no job waits or is held.
func (s *scene) nothingLeft() {
	s.Helper()
	keys := []string{s.prefix + ":scheduled"}
	for _, index := range []string{"ready", "priority", "processing", "active"} {
		keys = append(keys, s.prefix+":work:"+index)
	}
	// Redis removes a list or a set with its last entry.
	left, err := s.redis.Do(s.Context(), s.redis.B().Exists().Key(keys...).Build()).ToInt64()
	if err != nil {
		s.Fatalf("EXISTS: %v", err)
	}
	if left != 0 {
		s.Errorf("%d of the keys %q still have entries", left, keys)
	}
}

// until waits for something, and fails if it does not happen in time.
func (s *scene) until(limit time.Duration, what string, done func() bool) {
	s.Helper()
	for end := time.Now().Add(limit); !done(); time.Sleep(50 * time.Millisecond) {
		if time.Now().After(end) {
			s.Fatalf("after %v there is still not: %s", limit, what)
		}
	}
}

// program is a program under way.
type program struct {
	title   string
	process *os.Process
	input   io.WriteCloser
	replies chan reply
	ended   chan struct{} // closed when the process is gone and all that it printed is here
	err     error         // how it ended, to be read after that
	killed  bool

	mu      sync.Mutex
	printed bytes.Buffer
	runs    []run
	pauses  []string // "paused" and "resumed", as its worker noticed them
}

// start starts a program and waits until it is connected.
func (s *scene) start(in language, role string) *program {
	s.Helper()
	line := append(slices.Clone(s.setup.programs[in]), s.prefix)
	cmd := exec.CommandContext(s.Context(), line[0], line[1:]...) //nolint:gosec // our own programs
	p := &program{title: "the " + string(in) + " program that " + role, replies: make(chan reply, 16), ended: make(chan struct{})}
	var err error
	if p.input, err = cmd.StdinPipe(); err != nil {
		s.Fatal(err)
	}
	output, err := cmd.StdoutPipe()
	if err != nil {
		s.Fatal(err)
	}
	trouble, err := cmd.StderrPipe()
	if err != nil {
		s.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		s.Fatal(err)
	}
	p.process = cmd.Process
	var reading sync.WaitGroup
	reading.Go(func() { p.follow(output, p.take) })
	reading.Go(func() { p.follow(trouble, func([]byte) {}) })
	go func() {
		reading.Wait()
		p.err = cmd.Wait()
		close(p.ended)
	}()
	s.programs = append(s.programs, p)
	s.Cleanup(p.kill)
	p.answer(s)
	return p
}

// follow keeps each line that a program prints and passes it on.
func (p *program) follow(output io.Reader, take func(line []byte)) {
	for lines := bufio.NewReader(output); ; {
		line, err := lines.ReadBytes('\n')
		if len(line) > 0 {
			p.mu.Lock()
			p.printed.Write(line)
			p.mu.Unlock()
			take(line)
		}
		if err != nil {
			return
		}
	}
}

func (p *program) take(line []byte) {
	var m message
	if json.Unmarshal(line, &m) != nil {
		return // Whoever waits for the line fails, and shows it.
	}
	if m.Reply != nil {
		p.replies <- *m.Reply
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if m.Run != nil {
		m.Run.at = time.Now()
		p.runs = append(p.runs, *m.Run)
	}
	if m.Queue != "" {
		p.pauses = append(p.pauses, m.Queue)
	}
}

func (p *program) text() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.printed.String()
}

// began returns the runs that have begun so far.
func (p *program) began() []run {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Clone(p.runs)
}

// noticed returns the pauses, and the ends of pauses, that the program has noticed so far.
func (p *program) noticed() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Clone(p.pauses)
}

// send gives a program a command. Every command has to be followed by a call of answer.
func (p *program) send(s *scene, c command) {
	s.Helper()
	if err := json.NewEncoder(p.input).Encode(c); err != nil {
		s.Fatalf("%s takes no command: %v", p.title, err)
	}
}

func (p *program) answer(s *scene) reply {
	s.Helper()
	select {
	case r := <-p.replies:
		if r.Error != "" {
			s.Fatalf("%s answered with an error: %s", p.title, r.Error)
		}
		return r
	case <-p.ended:
		s.Fatalf("%s ended without an answer: %v", p.title, p.err)
	case <-time.After(patience):
		s.Fatalf("%s does not answer", p.title)
	}
	return reply{}
}

func (p *program) ask(s *scene, c command) reply {
	s.Helper()
	p.send(s, c)
	return p.answer(s)
}

// add adds a job and returns its id.
func (p *program) add(s *scene, j newJob) string {
	s.Helper()
	ids := p.ask(s, command{Do: "add", Jobs: []newJob{j}}).IDs
	if len(ids) != 1 || ids[0] == "" {
		s.Fatalf("%s added one job and returned the ids %q", p.title, ids)
	}
	return ids[0]
}

func (p *program) work(s *scene, b behaviour) {
	s.Helper()
	p.ask(s, command{Do: "work", Work: b})
}

// kill ends a program with SIGKILL.
func (p *program) kill() {
	p.killed = true
	_ = p.process.Kill() // It fails if the program has ended.
	<-p.ended
}

// stop lets a program end by itself, unless it was killed.
func (p *program) stop(s *scene) {
	s.Helper()
	if p.killed {
		return
	}
	_ = p.input.Close()
	select {
	case <-p.ended:
		if p.err != nil {
			s.Fatalf("%s did not end well: %v", p.title, p.err)
		}
	case <-time.After(patience):
		s.Fatalf("%s does not stop", p.title)
	}
}

func (s *scene) reader(in language) *program {
	s.Helper()
	if s.readers[in] == nil {
		s.readers[in] = s.start(in, "reads jobs")
	}
	return s.readers[in]
}

// reach waits until all these jobs have a status.
func (s *scene) reach(status string, ids ...string) {
	s.Helper()
	s.until(patience, "every job is "+status, func() bool {
		jobs := s.reader(inGo).ask(s, command{Do: "read", IDs: ids}).Jobs
		return !slices.ContainsFunc(jobs, func(j job) bool { return j.Status != status })
	})
}

// check reads jobs in both languages and compares each with what it has to be.
func (s *scene) check(want ...job) {
	s.Helper()
	for _, in := range languages() {
		got := s.reader(in).ask(s, command{Do: "read", IDs: ids(want)}).Jobs
		if len(got) != len(want) {
			s.Fatalf("%s reads %d jobs, want %d", in, len(got), len(want))
		}
		for i, w := range want {
			g := got[i]
			if g.ID != w.ID || g.Status != w.Status || g.Attempt != w.Attempt || g.Error != w.Error ||
				g.Retryable != w.Retryable || !same(g.Result, w.Result) {
				s.Errorf("%s reads\n%s\nwant\n%s", in, show(g), show(w))
			}
		}
	}
}

// paused checks what both languages say about the queue.
func (s *scene) paused(want bool) {
	s.Helper()
	for _, in := range languages() {
		if got := s.reader(in).ask(s, command{Do: "paused"}).Paused; got != want {
			s.Errorf("%s says that the queue is paused: %v, want %v", in, got, want)
		}
	}
}

func show(j job) string {
	text, err := json.Marshal(j)
	if err != nil {
		return err.Error()
	}
	if j.Result == nil {
		return string(text) + " without a result"
	}
	return string(text)
}

// same compares JSON by value. No JSON at all is the same only as none. Numbers are compared as
// Node has them, so two whole numbers up to 2^53 - 1 are the same only if every digit is.
func same(a, b json.RawMessage) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	var x, y any
	return json.Unmarshal(a, &x) == nil && json.Unmarshal(b, &y) == nil && reflect.DeepEqual(x, y)
}
