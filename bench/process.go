package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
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
	shown    map[version]bool // whose cores are in the log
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
	b := &bench{address: address, dir: dir, shown: map[version]bool{}}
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
	Processor string `json:"processor"`
	Cores     int    `json:"cores"` // of the machine
	// OurCores lists the cores that this program may use, in the way of Linux, such as "0-2". Its
	// workers have the same ones, and WorkerCores is how many they are.
	OurCores    string `json:"ourCores"`
	WorkerCores int    `json:"workerCores"`
	// RedisCores lists those of Redis. It is empty if Redis is not a process of this machine.
	RedisCores string `json:"redisCores,omitempty"`
	// BesideRedis lists the cores that are other threads of the same cores of the processor as those of
	// Redis. Linux counts each thread as a core. What runs on one of them slows Redis down, and is slowed
	// down by it.
	BesideRedis string `json:"besideRedis,omitempty"`
	Kernel      string `json:"kernel"`
	Go          string `json:"go"`
	Node        string `json:"node"`
	Redis       string `json:"redis"`
	GoCommit    string `json:"goCommit"`   // of this repository
	NodeCommit  string `json:"nodeCommit"` // of the Node project
}

func (b *bench) describe(ctx context.Context, project string) (Machine, error) {
	// runtime.NumCPU counts the cores that this program may use, which need not be all.
	m := Machine{WorkerCores: runtime.NumCPU(), Go: runtime.Version()}
	processors, err := os.ReadFile("/proc/cpuinfo")
	if err != nil {
		return m, err
	}
	m.Processor = valueOf(string(processors), "model name")
	m.Cores = countOf(string(processors), "processor")
	status, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return m, err
	}
	m.OurCores = valueOf(string(status), coresAllowed)
	if address, err := url.Parse(b.address); err == nil {
		m.RedisCores = coresOfRedis(address.Port())
	}
	if theirs, err := coreList(m.RedisCores); err == nil {
		beside, err := threadsBeside(theirs, threadsOf)
		if err != nil {
			return m, fmt.Errorf("find the threads of the cores of Redis: %w", err)
		}
		m.BesideRedis = listOf(beside)
	}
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

// coresAllowed is the line in the file status of a process that lists the cores it may use.
const coresAllowed = "Cpus_allowed_list"

// coresOfRedis returns the cores that the Redis server with this port may use, or nothing if it is
// not among the processes of this machine. A server in a container is among them.
func coresOfRedis(port string) string {
	names, err := filepath.Glob("/proc/[0-9]*/comm")
	if err != nil {
		return ""
	}
	var found []string
	for _, name := range names {
		folder := filepath.Dir(name)
		program, err := os.ReadFile(name) //nolint:gosec // a file that the kernel writes
		if err != nil || strings.TrimSpace(string(program)) != "redis-server" {
			continue // Processes come and go.
		}
		status, err := os.ReadFile(filepath.Join(folder, "status")) //nolint:gosec // as above
		if err != nil {
			continue
		}
		cores := valueOf(string(status), coresAllowed)
		// Redis names its process after the address that it listens on.
		line, err := os.ReadFile(filepath.Join(folder, "cmdline")) //nolint:gosec // as above
		if err == nil && strings.Contains(string(line), ":"+port) {
			return cores
		}
		found = append(found, cores)
	}
	if len(found) == 1 {
		return found[0]
	}
	return ""
}

// coreList reads a list of cores as Linux writes it, for example "0-2,7".
func coreList(text string) (map[int]bool, error) {
	const most = 1 << 16 // more than any machine has
	cores := map[int]bool{}
	for part := range strings.SplitSeq(text, ",") {
		first, last, more := strings.Cut(part, "-")
		from, err := strconv.Atoi(first)
		to := from
		if err == nil && more {
			to, err = strconv.Atoi(last)
		}
		if err != nil || from < 0 || to < from || to > most {
			return nil, fmt.Errorf("%q is no list of cores", text)
		}
		for core := from; core <= to; core++ {
			cores[core] = true
		}
	}
	return cores, nil
}

// threadsOf returns what Linux says about a core: the list of those that are threads of the same core
// of the processor, with itself.
func threadsOf(core int) (string, error) {
	name := fmt.Sprintf("/sys/devices/system/cpu/cpu%d/topology/thread_siblings_list", core)
	text, err := os.ReadFile(name) //nolint:gosec // a file that the kernel writes
	return strings.TrimSpace(string(text)), err
}

// threadsBeside returns the cores that are threads of the same cores of the processor as these, without
// these themselves.
func threadsBeside(cores map[int]bool, read func(core int) (string, error)) ([]int, error) {
	beside := map[int]bool{}
	for core := range cores {
		text, err := read(core)
		if err != nil {
			return nil, err
		}
		threads, err := coreList(text)
		if err != nil {
			return nil, err
		}
		for thread := range threads {
			if !cores[thread] {
				beside[thread] = true
			}
		}
	}
	return slices.Sorted(maps.Keys(beside)), nil
}

// listOf writes cores as a list, for example "0,1,5".
func listOf(cores []int) string {
	texts := make([]string, len(cores))
	for i, core := range cores {
		texts[i] = strconv.Itoa(core)
	}
	return strings.Join(texts, ",")
}

// apart reports whether Redis has its cores for itself: none that this program or a worker may use.
func (m Machine) apart() bool {
	ours, err := coreList(m.OurCores)
	if err != nil {
		return false
	}
	theirs, err := coreList(m.RedisCores)
	if err != nil {
		return false
	}
	for core := range theirs {
		if ours[core] {
			return false
		}
	}
	return true
}

// alone reports whether Redis also has for itself every core of the processor that it runs on: this
// program and the workers may use none of the threads beside it. Then no version can slow Redis down
// more than the other by where its threads happen to run.
func (m Machine) alone() bool {
	ours, err := coreList(m.OurCores)
	if err != nil || !m.apart() {
		return false
	}
	if m.BesideRedis == "" {
		return true
	}
	beside, err := coreList(m.BesideRedis)
	if err != nil {
		return false
	}
	for core := range beside {
		if ours[core] {
			return false
		}
	}
	return true
}

// separate returns an error unless Redis is alone, which is what the flag -separate asks for.
func (m Machine) separate() error {
	switch {
	case !m.apart():
		return errors.New("-separate asks for cores that Redis has for itself, and it has none")
	case !m.alone():
		return fmt.Errorf("-separate asks that the workers and this program may not use the other threads of the cores of Redis (%s), "+
			"and they may: %s", m.BesideRedis, m.OurCores)
	}
	return nil
}

// cores says who may use which cores, for the log and the table.
func (m Machine) cores() string {
	text := fmt.Sprintf("%d cores, of which the workers and this program may use %d (%s)", m.Cores, m.WorkerCores, m.OurCores)
	switch {
	case m.RedisCores == "":
		return text + "; Redis is not a process of this machine"
	case !m.apart():
		return text + ", which Redis shares with them (" + m.RedisCores + ")"
	case m.BesideRedis == "":
		return text + ", and Redis has others for itself (" + m.RedisCores + ")"
	case m.alone():
		return text + ", and Redis has others for itself (" + m.RedisCores + "), whose other threads they may not use (" + m.BesideRedis + ")"
	default:
		return text + ", and Redis has others for itself (" + m.RedisCores + "), whose other threads they may use (" + m.BesideRedis + ")"
	}
}

// countOf returns how many lines have a name and a colon.
func countOf(text, name string) (n int) {
	for line := range strings.Lines(text) {
		key, _, found := strings.Cut(line, ":")
		if found && strings.TrimSpace(key) == name {
			n++
		}
	}
	return n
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
		if err := b.checkCores(v, p); err != nil {
			g.kill()
			return nil, err
		}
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

// checkCores returns an error unless a worker may use the same cores as this program. A process gets
// them from the one that starts it. The first worker of each version gets a line in the log.
func (b *bench) checkCores(v version, p *process) error {
	status, err := p.read("status")
	if err != nil {
		return err
	}
	cores := valueOf(status, coresAllowed)
	if cores != b.machine.OurCores {
		return fmt.Errorf("a worker of %s may use the cores %q, and this program %q", v, cores, b.machine.OurCores)
	}
	if !b.shown[v] {
		b.shown[v] = true
		fmt.Printf("  a worker of %s may use the cores %s\n", v, cores)
	}
	return nil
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

// busyTime returns for how many hundredths of a second each core of the machine has been busy so far,
// with whatever ran on it.
func busyTime() (map[int]int64, error) {
	stat, err := os.ReadFile("/proc/stat")
	if err != nil {
		return nil, err
	}
	return parseBusyTime(string(stat))
}

// parseBusyTime reads the file /proc/stat, which has a line for each core: its name, and then the time
// it spent for users, for users with low priority and for the system, without work, waiting for a disk,
// and for interrupts of two kinds.
func parseBusyTime(stat string) (map[int]int64, error) {
	busy := map[int]int64{}
	for line := range strings.Lines(stat) {
		fields := strings.Fields(line)
		if len(fields) == 0 {
			continue
		}
		number, isCore := strings.CutPrefix(fields[0], "cpu")
		if !isCore || number == "" {
			continue // other numbers, or all cores together
		}
		core, err := strconv.Atoi(number)
		if err != nil || len(fields) < 8 {
			return nil, fmt.Errorf("the time of a core cannot be read: %q", line)
		}
		for _, i := range []int{1, 2, 3, 6, 7} {
			part, err := strconv.ParseInt(fields[i], 10, 64)
			if err != nil {
				return nil, fmt.Errorf("the time of a core cannot be read: %q", line)
			}
			busy[core] += part
		}
	}
	if len(busy) == 0 {
		return nil, errors.New("/proc/stat names no core")
	}
	return busy, nil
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
