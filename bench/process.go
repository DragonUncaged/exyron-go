package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/redis/rueidis"

	"github.com/DragonUncaged/exyron-go/bench/internal/work"
)

// bench is what all measurements share.
type bench struct {
	address  string
	dir      string // for the programs
	programs map[version][]string
	redis    rueidis.Client
	machine  Machine
}

// prepare builds the Go worker, and puts the Node worker where it finds the packages it imports. It
// has to run in the folder of this module.
func prepare(ctx context.Context, address, project string) (_ *bench, err error) {
	if runtime.GOOS != "linux" {
		return nil, errors.New("this runs on Linux only, where /proc tells the memory of a process")
	}
	if err := checkAddress(address); err != nil {
		return nil, err
	}
	if !filepath.IsAbs(project) {
		return nil, fmt.Errorf("%s is not set to the absolute path of the Node project", nodeVariable)
	}
	dir, err := os.MkdirTemp("", "bench-")
	if err != nil {
		return nil, err
	}
	b := &bench{address: address, dir: dir}
	defer func() {
		if err != nil {
			err = errors.Join(err, b.close())
		}
	}()

	program := filepath.Join(dir, "goworker")
	if _, err := output(ctx, "go", "build", "-o", program, "./goworker"); err != nil {
		return nil, err
	}
	scope := filepath.Join(dir, "node_modules", "@exyron")
	if err := os.MkdirAll(scope, 0o750); err != nil {
		return nil, err
	}
	for _, name := range []string{"core", "backend-redis"} {
		folder := filepath.Join(project, "packages", name)
		if _, err := os.Stat(filepath.Join(folder, "dist", "index.js")); err != nil { //nolint:gosec // The variable is there to name this folder.
			return nil, fmt.Errorf("the Node package %s is not built: %w", name, err)
		}
		if err := os.Symlink(folder, filepath.Join(scope, name)); err != nil {
			return nil, err
		}
	}
	source, err := os.ReadFile("nodeworker/main.mjs")
	if err != nil {
		return nil, err
	}
	script := filepath.Join(dir, "main.mjs")
	if err := os.WriteFile(script, source, 0o600); err != nil { //nolint:gosec // in a folder of our own
		return nil, err
	}
	b.programs = map[version][]string{inGo: {program}, inNode: {"node", script}, inNodes: {"node", script}}

	option, err := rueidis.ParseURL(address)
	if err != nil {
		return nil, fmt.Errorf("%s cannot be read", addressVariable) // The cause quotes the URL.
	}
	option.DisableCache = true
	option.ForceSingleClient = true
	if b.redis, err = rueidis.NewClient(option); err != nil {
		return nil, err
	}
	b.machine, err = b.describe(ctx, project)
	return b, err
}

func (b *bench) close() error {
	if b.redis != nil {
		b.redis.Close()
	}
	return os.RemoveAll(b.dir) //nolint:gosec // the folder that prepare has made
}

// checkAddress refuses the ports where a Redis or a Postgres with real data is likely to be.
func checkAddress(address string) error {
	u, err := url.Parse(address)
	if err != nil || u.Host == "" {
		return fmt.Errorf("%s is not set to a URL, for example redis://127.0.0.1:6390", addressVariable)
	}
	switch port := u.Port(); port {
	case "", "6379":
		return fmt.Errorf("%s names port 6379, where this does not run", addressVariable)
	case "5432":
		return fmt.Errorf("%s names port 5432, where this does not run", addressVariable)
	}
	return nil
}

// output runs a program to its end and returns what it prints.
func output(ctx context.Context, name string, args ...string) (string, error) {
	cmd := exec.CommandContext(ctx, name, args...) //nolint:gosec // only programs that are named here
	cmd.Stderr = os.Stderr
	text, err := cmd.Output()
	if err != nil {
		return "", fmt.Errorf("%s: %w", name, err)
	}
	return strings.TrimSpace(string(text)), nil
}

// Machine says what the numbers were measured on, and with which versions.
type Machine struct {
	Processor  string `json:"processor"`
	Cores      int    `json:"cores"`
	Kernel     string `json:"kernel"`
	Go         string `json:"go"`
	Node       string `json:"node"`
	Redis      string `json:"redis"`
	GoCommit   string `json:"goCommit"`   // of this repository
	NodeCommit string `json:"nodeCommit"` // of the Node project
}

func (b *bench) describe(ctx context.Context, project string) (Machine, error) {
	m := Machine{Cores: runtime.NumCPU(), Go: runtime.Version()}
	processors, err := os.ReadFile("/proc/cpuinfo")
	if err != nil {
		return m, err
	}
	m.Processor = valueOf(string(processors), "model name")
	kernel, err := os.ReadFile("/proc/sys/kernel/osrelease")
	if err != nil {
		return m, err
	}
	m.Kernel = strings.TrimSpace(string(kernel))
	info, err := b.redis.Do(ctx, b.redis.B().Info().Section("server").Build()).ToString()
	if err != nil {
		return m, err
	}
	m.Redis = valueOf(info, "redis_version")
	if m.Node, err = output(ctx, "node", "--version"); err != nil {
		return m, err
	}
	if m.GoCommit, err = output(ctx, "git", "rev-parse", "HEAD"); err != nil {
		return m, err
	}
	m.NodeCommit, err = output(ctx, "git", "-C", project, "rev-parse", "HEAD")
	return m, err
}

// valueOf returns what follows a name and a colon in the first line that has them, or nothing.
func valueOf(text, name string) string {
	for line := range strings.Lines(text) {
		key, value, found := strings.Cut(line, ":")
		if found && strings.TrimSpace(key) == name {
			return strings.TrimSpace(value)
		}
	}
	return ""
}

// group is the processes of a version that work on one queue.
type group struct{ members []*process }

type process struct {
	cmd    *exec.Cmd
	input  io.WriteCloser
	output *bufio.Reader
}

// startWorkers starts one process for each number of slots and waits until all are connected.
func (b *bench) startWorkers(ctx context.Context, prefix string, kind work.Kind, v version, slots []int, variables ...string) (*group, error) {
	g := &group{}
	for _, n := range slots {
		line := slices.Concat(b.programs[v], []string{prefix, string(kind), strconv.Itoa(n)})
		cmd := exec.CommandContext(ctx, line[0], line[1:]...) //nolint:gosec // our own programs
		// Nothing else is passed on, so that no variable changes how Go or Node works.
		cmd.Env = slices.Concat([]string{
			"PATH=" + os.Getenv("PATH"), "HOME=" + os.Getenv("HOME"), addressVariable + "=" + b.address, "NODE_ENV=production",
		}, variables)
		cmd.Stderr = os.Stderr
		p := &process{cmd: cmd}
		var err error
		if p.input, err = cmd.StdinPipe(); err != nil {
			g.kill()
			return nil, err
		}
		stdout, err := cmd.StdoutPipe()
		if err != nil {
			g.kill()
			return nil, err
		}
		p.output = bufio.NewReader(stdout)
		if err := cmd.Start(); err != nil {
			g.kill()
			return nil, err
		}
		g.members = append(g.members, p)
	}
	for _, p := range g.members {
		line, err := p.output.ReadString('\n')
		if err == nil && line != "ready\n" {
			err = fmt.Errorf("it printed %q", line)
		}
		if err != nil {
			g.kill()
			return nil, fmt.Errorf("a worker did not get ready: %w", err)
		}
	}
	return g, nil
}

// begin lets the workers take jobs.
func (g *group) begin() error {
	for _, p := range g.members {
		if _, err := io.WriteString(p.input, "go\n"); err != nil {
			return fmt.Errorf("a worker takes no command: %w", err)
		}
	}
	return nil
}

// stop lets the workers end by themselves and returns their reports as one.
func (g *group) stop() (work.Report, error) {
	var all work.Report
	for _, p := range g.members {
		if err := p.input.Close(); err != nil {
			return all, err
		}
	}
	for _, p := range g.members {
		text, err := io.ReadAll(p.output)
		if err := errors.Join(err, p.cmd.Wait()); err != nil {
			return all, fmt.Errorf("a worker did not end well: %w", err)
		}
		var r work.Report
		if err := json.Unmarshal(text, &r); err != nil {
			return all, fmt.Errorf("a worker printed %.100q: %w", text, err)
		}
		all.Ran += r.Ran
		all.Waits = append(all.Waits, r.Waits...)
	}
	return all, nil
}

// kill ends what is left of the processes.
func (g *group) kill() {
	for _, p := range g.members {
		_ = p.cmd.Process.Kill() // It fails if the process has ended.
		_ = p.cmd.Wait()
	}
}

// Memory is the memory of a process in bytes, as Linux counts it.
type Memory struct {
	Resident int64 `json:"resident"`
	Highest  int64 `json:"highest"`  // that Resident has been
	Private  int64 `json:"private"`  // the part of Resident that is no file
	FromFile int64 `json:"fromFile"` // the part of Resident that is, mostly the program itself
	// Proportional is Resident with everything that several processes share divided among them.
	Proportional int64 `json:"proportional"`
}

const megabyte = 1e6

func (m Memory) now() float64          { return float64(m.Resident) / megabyte }
func (m Memory) highest() float64      { return float64(m.Highest) / megabyte }
func (m Memory) proportional() float64 { return float64(m.Proportional) / megabyte }

// sum adds up a number of several processes.
func sum(list []Memory, of func(Memory) float64) (total float64) {
	for _, m := range list {
		total += of(m)
	}
	return total
}

func (g *group) memory() ([]Memory, error) {
	var list []Memory
	for _, p := range g.members {
		status, err := p.read("status")
		if err != nil {
			return nil, err
		}
		rollup, err := p.read("smaps_rollup")
		if err != nil {
			return nil, err
		}
		m, err := parseMemory(status, rollup)
		if err != nil {
			return nil, err
		}
		list = append(list, m)
	}
	return list, nil
}

// parseMemory reads the files status and smaps_rollup of a process.
func parseMemory(status, rollup string) (m Memory, err error) {
	for _, field := range []struct {
		text, name string
		to         *int64
	}{
		{status, "VmRSS", &m.Resident},
		{status, "VmHWM", &m.Highest},
		{status, "RssAnon", &m.Private},
		{status, "RssFile", &m.FromFile},
		{rollup, "Pss", &m.Proportional},
	} {
		value, unit, _ := strings.Cut(valueOf(field.text, field.name), " ")
		n, err := strconv.ParseInt(value, 10, 64)
		if err != nil || unit != "kB" {
			return m, fmt.Errorf("the memory of the process has no %s: %q", field.name, value+" "+unit)
		}
		*field.to = n * 1024 // Linux writes kB and means KiB.
	}
	return m, nil
}

// processorTime returns how long the processes have computed so far, on all cores together.
func (g *group) processorTime() (total time.Duration, err error) {
	for _, p := range g.members {
		stat, err := p.read("stat")
		if err != nil {
			return 0, err
		}
		spent, err := parseProcessorTime(stat)
		if err != nil {
			return 0, err
		}
		total += spent
	}
	return total, nil
}

// parseProcessorTime reads the file stat of a process.
func parseProcessorTime(stat string) (time.Duration, error) {
	// The name of the program comes second, in brackets, and may have spaces and brackets.
	fields := strings.Fields(stat[strings.LastIndex(stat, ")")+1:])
	if len(fields) < 13 {
		return 0, fmt.Errorf("the processor time of the process cannot be read: %q", stat)
	}
	user, err := strconv.ParseInt(fields[11], 10, 64)
	if err != nil {
		return 0, err
	}
	system, err := strconv.ParseInt(fields[12], 10, 64)
	if err != nil {
		return 0, err
	}
	return time.Duration(user+system) * 10 * time.Millisecond, nil // Linux counts in hundredths of a second.
}

func (p *process) read(name string) (string, error) {
	text, err := os.ReadFile(filepath.Join("/proc", strconv.Itoa(p.cmd.Process.Pid), name)) //nolint:gosec // a file of our own process
	return string(text), err
}
