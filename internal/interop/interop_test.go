// Package interop tests the Go and the Node version of Exyron on one queue. It starts a small program
// for each, goprogram and nodeprogram, as processes that share nothing but a Redis.
package interop

import (
	"encoding/json"
	"fmt"
	"slices"
	"testing"
	"time"
)

// Each case is named in .github/workflows/ci.yml too, where a case that did not run is a failure.
func TestInterop(t *testing.T) {
	shared := prepare(t)
	run := func(name string, test func(s *scene)) {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			s := newScene(t, shared)
			test(s)
			for _, p := range s.programs {
				p.stop(s)
			}
		})
	}
	for _, l := range languages() { // the slow ones first
		run("LongIn"+string(l), func(s *scene) { long(s, l) })
		run("Kill"+string(l), func(s *scene) { killed(s, l) })
	}
	for _, from := range languages() {
		for _, to := range languages() {
			run(string(from)+"To"+string(to), func(s *scene) { addAndWork(s, from, to) })
		}
	}
	for _, l := range languages() {
		run("FailIn"+string(l), func(s *scene) { failed(s, l) })
		run("PauseIn"+string(l), func(s *scene) { pausedBy(s, l) })
	}
	run("CallGoToGo", func(s *scene) { called(s, inGo, inGo) })
	run("CallGoToNode", func(s *scene) { called(s, inGo, inNode) })
	run("CallNodeToGo", func(s *scene) { called(s, inNode, inGo) })
	run("CallsInRow", calledInRow)
	run("IdleGo", idle)
	run("Together", together)
}

// text has what the two languages escape in different ways.
const text = `"Grüße, 東京 🚀 \u2028 \u0000 \u007f \\ \/ \" <a href='x'>&amp;</a>"`

// addAndWork adds jobs in one language and runs them in one.
func addAndWork(s *scene, from, to language) {
	payloads := []string{
		text, `0.1`, `-1234.5678`, `1e-7`, `1e21`, `9007199254740991`, `-9007199254740991`, `[]`, `{}`, `null`, `""`, `false`,
		`{"list": [], "object": {}, "nothing": null, "deep": [[1.5, {"a": [null]}]], "ключ": "значение"}`,
	}
	var jobs []newJob
	for _, payload := range payloads {
		jobs = append(jobs, newJob{Name: "echo", Payload: json.RawMessage(payload)})
	}
	jobs = append(
		jobs,
		newJob{Name: "typed", Payload: json.RawMessage(
			`{"text": ` + text + `, "fraction": 0.1, "whole": 9007199254740991, "list": [], "object": {}, "nothing": null}`,
		)},
		newJob{Name: "silent", Payload: json.RawMessage(`{"n": 1}`)},
		newJob{Name: "echo", Payload: json.RawMessage(`"first"`), Priority: 7},
	)
	const delay = 3 * time.Second
	delayed := newJob{Name: "echo", Payload: json.RawMessage(`"last"`), Delay: int(delay.Milliseconds())}

	adder := s.start(from, "adds")
	var want []job
	for _, j := range jobs {
		w := job{ID: adder.add(s, j), Status: "completed", Attempt: 1, Result: j.Payload}
		if j.Name == "silent" {
			w.Result = nil
		}
		want = append(want, w)
	}
	began := time.Now()
	last := job{ID: adder.add(s, delayed), Status: "scheduled", Attempt: 1}
	s.check(last)
	last.Status, last.Result = "completed", delayed.Payload
	jobs, want = append(jobs, delayed), append(want, last)

	// The job with a priority was added after those without one, and has to run before them.
	order := []int{len(jobs) - 2}
	for i := range len(jobs) - 2 {
		order = append(order, i)
	}
	order = append(order, len(jobs)-1)

	worker := s.start(to, "works")
	worker.work(s, behaviour{Slots: 1})
	s.until(patience, "every job has run", func() bool { return len(worker.began()) >= len(jobs) })
	s.reach("completed", ids(want)...)
	worker.stop(s)

	runs := worker.began()
	if len(runs) != len(jobs) {
		s.Errorf("there were %d runs of %d jobs", len(runs), len(jobs))
	}
	for i, r := range runs[:len(jobs)] {
		at := order[i]
		if r.ID != want[at].ID || r.Attempt != 1 || !same(r.Payload, jobs[at].Payload) {
			s.Errorf("run %d is of the job %s, attempt %d, with the payload\n%s\nwant the job %s, attempt 1, with\n%s",
				i+1, r.ID, r.Attempt, r.Payload, want[at].ID, jobs[at].Payload)
		}
	}
	if waited := runs[len(jobs)-1].at.Sub(began); waited < delay {
		s.Errorf("the job with a delay of %v ran after %v", delay, waited)
	}
	s.check(want...)
	s.nothingLeft()
}

// failed lets runs fail in one language. The other one does the next run of one job, and reads
// another job as dead.
func failed(s *scene, in language) {
	const (
		reason  = "der Drucker brennt 🔥: \"<&>\" \\"
		backoff = 8000 // Time enough to stop the first worker before the second run.
	)
	payload := json.RawMessage(text)
	adder := s.start(in.other(), "adds")
	again := adder.add(s, newJob{Name: "echo", Payload: payload, Attempts: 2, Backoff: backoff})
	dead := adder.add(s, newJob{Name: "echo", Payload: payload, Attempts: 2, Backoff: 10})

	failing := s.start(in, "fails")
	failing.work(s, behaviour{Slots: 2, Fail: reason})
	s.until(patience, "one run of the first job and two of the other", func() bool { return len(failing.began()) >= 3 })
	s.reach("dead", dead)
	s.reach("pending", again)
	failing.stop(s)
	buried := job{ID: dead, Status: "dead", Attempt: 2, Error: reason}
	s.check(job{ID: again, Status: "pending", Attempt: 2, Error: reason, Retryable: true}, buried)
	checkRuns(s, failing, map[string][]int{again: {1}, dead: {1, 2}}, payload)

	next := s.start(in.other(), "does the next run")
	next.work(s, behaviour{Slots: 2})
	s.reach("completed", again)
	next.stop(s)
	// A completed job keeps the error of the run before.
	s.check(job{ID: again, Status: "completed", Attempt: 2, Result: payload, Error: reason, Retryable: true}, buried)
	checkRuns(s, next, map[string][]int{again: {2}}, payload)
	s.nothingLeft()
}

// checkRuns compares the runs in a program with the attempts that each job has to have there.
func checkRuns(s *scene, p *program, want map[string][]int, payload json.RawMessage) {
	s.Helper()
	got := map[string][]int{}
	for _, r := range p.began() {
		got[r.ID] = append(got[r.ID], r.Attempt)
		if !same(r.Payload, payload) {
			s.Errorf("%s got the payload\n%s\nwant\n%s", p.title, r.Payload, payload)
		}
	}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		s.Errorf("%s made these attempts of each job: %v, want %v", p.title, got, want)
	}
}

// pausedBy pauses and resumes the queue in one language while a worker of the other one runs.
func pausedBy(s *scene, in language) {
	payload := json.RawMessage(`"hello"`)
	worker := s.start(in.other(), "works")
	worker.work(s, behaviour{Slots: 1})
	client := s.start(in, "pauses")
	before := client.add(s, newJob{Name: "echo", Payload: payload})
	s.reach("completed", before)

	client.ask(s, command{Do: "pause"})
	s.paused(true)
	s.until(patience, "the worker notices the pause", func() bool { return slices.Equal(worker.noticed(), []string{"paused"}) })
	during := client.add(s, newJob{Name: "echo", Payload: payload})
	time.Sleep(4 * time.Second) // Nothing may happen, and a worker looks about once a second.
	checkRuns(s, worker, map[string][]int{before: {1}}, payload)
	s.check(job{ID: during, Status: "pending", Attempt: 1})

	client.ask(s, command{Do: "resume"})
	s.paused(false)
	s.until(patience, "the worker notices the end of the pause", func() bool {
		return slices.Equal(worker.noticed(), []string{"paused", "resumed"})
	})
	s.reach("completed", during)
	worker.stop(s)
	checkRuns(s, worker, map[string][]int{before: {1}, during: {1}}, payload)
	s.nothingLeft()
}

// killed kills a worker while it runs jobs. A worker of the other language has to finish them.
func killed(s *scene, in language) {
	const (
		slots = 2
		// Nobody may take a job sooner than 60 seconds after the last sign of its worker. A worker
		// looks every 30 seconds, so it has the job after 90 at most. The rest is for a slow machine.
		tooSoon = 55 * time.Second
		tooLate = 2 * time.Minute
	)
	payload := json.RawMessage(`"hello"`)
	adder := s.start(in.other(), "adds")
	all := map[string][]int{}
	var want []job
	for range 5 {
		id := adder.add(s, newJob{Name: "echo", Payload: payload})
		all[id] = []int{1}
		want = append(want, job{ID: id, Status: "completed", Attempt: 1, Result: payload})
	}

	victim := s.start(in, "is killed")
	victim.work(s, behaviour{Slots: slots, Hang: true})
	s.until(patience, "both slots have a job", func() bool { return len(victim.began()) == slots })
	victim.kill()
	held := victim.began()
	for _, r := range held {
		s.check(job{ID: r.ID, Status: "active", Attempt: 1})
	}

	heir := s.start(in.other(), "takes over")
	heir.work(s, behaviour{Slots: slots})
	s.until(tooLate, "the other worker has run every job", func() bool { return len(heir.began()) >= len(all) })
	s.reach("completed", ids(want)...)
	heir.stop(s)

	checkRuns(s, heir, all, payload)
	for _, first := range held {
		for _, second := range heir.began() {
			if waited := second.at.Sub(first.at); second.ID == first.ID && waited < tooSoon {
				s.Errorf("the job %s was taken over after only %v", first.ID, waited)
			}
		}
	}
	s.check(want...)
	s.nothingLeft()
}

// long runs a job for longer than a program may be silent. A worker of the other language, which has
// free slots and looks for lost jobs all that time, must leave it alone.
func long(s *scene, in language) {
	// Without a sign of life, a job is free after 60 seconds, and a worker looks every 30 seconds. So
	// it would be taken over after 90 at most.
	const (
		length = 95 * time.Second
		limit  = 3 * time.Minute // of the job, which is 30 seconds unless it says otherwise
	)
	payload := json.RawMessage(`"hello"`)
	echo := newJob{Name: "echo", Payload: payload}
	beside := s.start(in.other(), "works beside it")
	slow := echo
	slow.Timeout = int(limit.Milliseconds())
	held := beside.add(s, slow)

	holder := s.start(in, "runs the long job")
	holder.work(s, behaviour{Slots: 1, Wait: int(length.Milliseconds())})
	s.until(patience, "the long job has begun", func() bool { return len(holder.began()) == 1 })
	began := holder.began()[0].at
	beside.work(s, behaviour{Slots: 2})

	// The holder has no free slot, so these two show that the other worker runs, at the start and
	// shortly before the end.
	first := beside.add(s, echo)
	s.reach("completed", first)
	time.Sleep(time.Until(began.Add(length - 2*time.Second)))
	last := beside.add(s, echo)
	s.reach("completed", last)
	s.reach("completed", held)
	if took := time.Since(began); took < length {
		s.Errorf("the long job was completed after only %v", took)
	}
	holder.stop(s)
	beside.stop(s)

	checkRuns(s, holder, map[string][]int{held: {1}}, payload)
	checkRuns(s, beside, map[string][]int{first: {1}, last: {1}}, payload)
	var want []job
	for _, id := range []string{held, first, last} {
		want = append(want, job{ID: id, Status: "completed", Attempt: 1, Result: payload})
	}
	s.check(want...)
	s.nothingLeft()
}

// idle gives a Go worker one job after the other, each when it has nothing to do.
func idle(s *scene) {
	const (
		jobs = 250
		// A worker that asks once a second would need about 250 seconds.
		limit = 20 * time.Second
	)
	payload := json.RawMessage(`"hello"`)
	adder := s.start(inNode, "adds")
	worker := s.start(inGo, "is idle")
	worker.work(s, behaviour{Slots: 1})

	all := map[string][]int{}
	var want []job
	began := time.Now()
	for range jobs {
		id := adder.add(s, newJob{Name: "echo", Payload: payload})
		for adder.ask(s, command{Do: "read", IDs: []string{id}}).Jobs[0].Status != "completed" {
			if time.Since(began) > limit {
				s.Fatalf("after %v only %d of %d jobs are done", limit, len(want), jobs)
			}
		}
		all[id] = []int{1}
		want = append(want, job{ID: id, Status: "completed", Attempt: 1, Result: payload})
		time.Sleep(20 * time.Millisecond) // The worker has asked for more by then, and found nothing.
	}
	s.Logf("%d jobs took %v", jobs, time.Since(began))
	worker.stop(s)
	checkRuns(s, worker, all, payload)
	s.check(want...)
	s.nothingLeft()
}

// called lets one language call several jobs at once, and the other one, or the same, run them.
func called(s *scene, from, to language) {
	const reason = "der Drucker brennt 🔥: \"<&>\" \\"
	var jobs []newJob
	var want []job
	for n := range 20 {
		payload := json.RawMessage(fmt.Sprintf(`{"n": %d, "text": %s}`, n, text))
		jobs = append(jobs, newJob{Name: "echo", Payload: payload})
		want = append(want, job{Status: "completed", Result: payload})
	}
	doomed, err := json.Marshal(reason)
	if err != nil {
		s.Fatal(err)
	}
	jobs = append(jobs, newJob{Name: "silent", Payload: json.RawMessage(`1`)},
		newJob{Name: "doomed", Payload: doomed, Attempts: 2, Backoff: 200})
	want = append(want, job{Status: "completed"}, job{Status: "dead", Error: reason})

	worker := s.start(to, "works")
	// No job has ended when the caller begins to wait for it.
	worker.work(s, behaviour{Slots: 5, Wait: 100})
	caller := s.start(from, "calls")
	answers := caller.ask(s, command{Do: "call", Jobs: jobs}).Jobs
	if len(answers) != len(jobs) {
		s.Fatalf("%s got %d answers, want %d", caller.title, len(answers), len(jobs))
	}
	for i, w := range want {
		if got := answers[i]; got.Status != w.Status || got.Error != w.Error || !same(got.Result, w.Result) {
			s.Errorf("%s called the job %s and got\n%s\nwant\n%s", caller.title, jobs[i].Payload, show(got), show(w))
		}
	}
	s.check(job{ID: answers[len(answers)-1].ID, Status: "dead", Attempt: 2, Error: reason})
	worker.stop(s)
	if runs := len(worker.began()); runs != len(jobs)+1 { // The last one had two.
		s.Errorf("there were %d runs of %d jobs", runs, len(jobs))
	}
	s.nothingLeft()
}

// calledInRow lets a Go program call one job after the other. No job has ended when it is read for
// the first time, so that something else has to tell the program.
func calledInRow(s *scene) {
	const (
		calls = 200
		// A program that looks once a second would need about 200 seconds.
		limit = 20 * time.Second
	)
	worker := s.start(inNode, "works")
	worker.work(s, behaviour{Slots: 1, Wait: 20})
	caller := s.start(inGo, "calls")
	jobs := make([]newJob, calls)
	for i := range jobs {
		jobs[i] = newJob{Name: "echo", Payload: json.RawMessage(fmt.Sprint(i))}
	}
	began := time.Now()
	answers := caller.ask(s, command{Do: "call", Jobs: jobs, InRow: true}).Jobs
	took := time.Since(began)
	s.Logf("%d calls took %v", calls, took)
	if took > limit {
		s.Errorf("%d calls took %v, want less than %v", calls, took, limit)
	}
	if len(answers) != calls {
		s.Fatalf("there are %d answers, want %d", len(answers), calls)
	}
	for i, got := range answers {
		if got.Status != "completed" || !same(got.Result, jobs[i].Payload) {
			s.Errorf("call %d got %s", i, show(got))
		}
	}
	worker.stop(s)
	s.nothingLeft()
}

// together lets both languages add jobs to one queue and work on it at the same time.
func together(s *scene) {
	const each = 200
	var programs []*program
	for _, l := range languages() {
		p := s.start(l, "adds and works")
		// Alone, one of them would need about 4 seconds for all jobs.
		p.work(s, behaviour{Slots: 5, Wait: 50})
		programs = append(programs, p)
	}
	payloads := map[string]json.RawMessage{}
	batches := make([][]newJob, len(programs))
	for i, p := range programs {
		for n := range each {
			payload := json.RawMessage(fmt.Sprintf(`{"from": %d, "n": %d}`, i, n))
			batches[i] = append(batches[i], newJob{Name: "echo", Payload: payload})
		}
		p.send(s, command{Do: "add", Jobs: batches[i]})
	}
	var want []job
	for i, p := range programs {
		added := p.answer(s).IDs
		if len(added) != each {
			s.Fatalf("%s added %d jobs, want %d", p.title, len(added), each)
		}
		for n, id := range added {
			payloads[id] = batches[i][n].Payload
			want = append(want, job{ID: id, Status: "completed", Attempt: 1, Result: batches[i][n].Payload})
		}
	}

	s.until(patience, "every job has run", func() bool {
		return len(programs[0].began())+len(programs[1].began()) >= len(want)
	})
	s.reach("completed", ids(want)...)
	runs := map[string]int{}
	for _, p := range programs {
		p.stop(s)
		began := p.began()
		if len(began) == 0 {
			s.Errorf("%s ran no job", p.title)
		}
		s.Logf("%s ran %d jobs", p.title, len(began))
		for _, r := range began {
			runs[r.ID]++
			if r.Attempt != 1 || !same(r.Payload, payloads[r.ID]) {
				s.Errorf("%s ran the job %s, attempt %d, with the payload %s, want attempt 1 with %s",
					p.title, r.ID, r.Attempt, r.Payload, payloads[r.ID])
			}
		}
	}
	for _, w := range want {
		if runs[w.ID] != 1 {
			s.Errorf("the job %s ran %d times", w.ID, runs[w.ID])
		}
	}
	s.check(want...)
	s.nothingLeft()
}

func ids(jobs []job) []string {
	list := make([]string, len(jobs))
	for i, j := range jobs {
		list[i] = j.ID
	}
	return list
}
