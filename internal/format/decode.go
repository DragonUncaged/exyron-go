package format

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	exyron "github.com/DragonUncaged/exyron-go"
	"github.com/DragonUncaged/exyron-go/internal/millis"
)

// Claim is one job from the reply of a script that claims.
type Claim struct {
	// ID and Token are what the claim is completed, failed and confirmed with, also if
	// the job cannot be read.
	ID, Token string
	// Job is nil if Err is set.
	Job *exyron.Job
	// Err is nil or a *RecordError.
	Err error
}

// RecordError says why a job in the store cannot be read.
type RecordError struct {
	ID string
	// Reason is the text to store when the job goes to the dead letters. Where the
	// Node version has a text for it, this is the same.
	Reason string
}

func (e *RecordError) Error() string { return fmt.Sprintf("job %q cannot be read: %s", e.ID, e.Reason) }

// DecodeClaims reads the reply of a script that claims: id, token and data for each
// job. For ackAndClaim, leave out the number at the start. A job that cannot be read
// has an error of its own and does not affect the others. The error that is returned
// is only for a reply that ends inside a job, and comes with the jobs before it.
func DecodeClaims(reply []string) ([]Claim, error) {
	claims := make([]Claim, 0, len(reply)/3)
	for ; len(reply) >= 3; reply = reply[3:] {
		claim := Claim{ID: reply[0], Token: reply[1]}
		if job, reason := decodeClaim(claim.ID, reply[2]); reason != "" {
			claim.Err = &RecordError{ID: claim.ID, Reason: reason}
		} else {
			claim.Job = job
		}
		claims = append(claims, claim)
	}
	if len(reply) > 0 {
		return claims, fmt.Errorf("the reply of the claim ends with %d values that are no job", len(reply))
	}
	return claims, nil
}

// Decode reads the hash of a job that was not claimed. It never fails: a field that
// cannot be read is taken as not set, so that a broken job can still be looked at.
func Decode(hash map[string]string) *exyron.Job {
	var r record
	for name, value := range hash {
		r.set(name, field{raw: value, set: true, plain: true})
	}
	job, _ := r.job()
	job.ID = r.id.text("")
	return job
}

// decodeClaim reads the data of a claimed job: a JSON list of names and values in turn.
// If a name comes twice, the last one counts. It returns the reason if it cannot.
func decodeClaim(id, data string) (job *exyron.Job, reason string) {
	var r record
	if !r.scan(data) {
		return nil, "The data of the claim is not a list of names and values"
	}
	switch {
	case id == "" || r.id.view("") != id:
		return nil, "The stored id does not match the claimed id"
	case !r.payload.set:
		return nil, "The stored payload is missing"
	}
	if job, reason = r.job(); reason != "" {
		return nil, reason
	}
	job.ID = id
	return job, ""
}

// field is the value of one field in a hash.
type field struct {
	raw   string
	set   bool
	plain bool // raw is the value itself, and not the inside of a JSON string
}

// view returns the value, or missing if there is no such field. It may be a part of the
// data of the claim, and would keep all of that in memory.
func (f field) view(missing string) string {
	switch {
	case !f.set:
		return missing
	case f.plain:
		return f.raw
	}
	return string(appendText(nil, f.raw))
}

// text returns the value to keep in a job, or missing if there is no such field.
func (f field) text(missing string) string {
	if f.plain {
		return strings.Clone(f.raw)
	}
	return f.view(missing)
}

// bytes returns the value in memory of its own.
func (f field) bytes() []byte {
	if f.plain {
		return []byte(f.raw)
	}
	return appendText(make([]byte, 0, len(f.raw)-strings.Count(f.raw, `\`)/2), f.raw)
}

// record holds the fields of a hash that a job is read from.
type record struct {
	id, queue, name, payload, status, priority, attempt, maxRetries field
	createdAt, startedAt, completedAt                               field
	ext, runAt, result, failure, meta                               field
}

func (r *record) set(name string, value field) {
	switch name {
	case "id":
		r.id = value
	case "queue":
		r.queue = value
	case "name":
		r.name = value
	case "payload":
		r.payload = value
	case "status":
		r.status = value
	case "priority":
		r.priority = value
	case "attempt":
		r.attempt = value
	case "max_retries":
		r.maxRetries = value
	case "created_at":
		r.createdAt = value
	case "started_at":
		r.startedAt = value
	case "completed_at":
		r.completedAt = value
	case "_ext":
		r.ext = value
	case "run_at":
		r.runAt = value
	case "result":
		r.result = value
	case "error":
		r.failure = value
	case "meta":
		r.meta = value
	}
}

// scan fills the record from the data of a claim. It reports whether data is a JSON
// list of texts with an even number of them.
func (r *record) scan(data string) bool {
	i := skipSpace(data, 0)
	if i >= len(data) || data[i] != '[' {
		return false
	}
	if i = skipSpace(data, i+1); i < len(data) && data[i] == ']' {
		return skipSpace(data, i+1) == len(data)
	}
	var name field
	for isName := true; ; isName = !isName {
		end, plain := skipString(data, i)
		if end < 0 {
			return false
		}
		text := field{raw: data[i+1 : end-1], set: true, plain: plain}
		switch {
		case isName:
			name = text
		case name.plain:
			r.set(name.raw, text)
		default:
			r.set(name.view(""), text)
		}
		if i = skipSpace(data, end); i >= len(data) {
			return false
		}
		if data[i] == ']' {
			return !isName && skipSpace(data, i+1) == len(data)
		}
		if data[i] != ',' {
			return false
		}
		i = skipSpace(data, i+1)
	}
}

// reader turns the values of a record into those of a job. It keeps the first reason
// why one cannot be read, and goes on as if that one were not set.
type reader struct{ reason string }

func (d *reader) refuse(name, problem string) {
	if d.reason == "" {
		d.reason = "The stored " + name + " is not " + problem
	}
}

// job builds the job without its id, and returns the first reason why it is not all there.
//
// The JSON fields come first and in the order in which the Node version reads them, so
// that both store the same reason for a job with several faults.
func (r *record) job() (*exyron.Job, string) {
	var d reader
	job := &exyron.Job{}
	var ext unpacked
	if text := d.json("_ext", r.ext); text != nil {
		ext = unpack(text)
	}
	job.Payload = json.RawMessage("null")
	if r.payload.set {
		job.Payload = d.json("payload", r.payload)
	}
	// These four change while the job lives. The scripts cannot rewrite _ext, so the
	// field of its own is the newer value.
	job.Result = notNull(ext.result)
	if r.result.set && r.result.raw != "" {
		job.Result = d.json("result", r.result)
	}
	failure := ext.failure
	if r.failure.set && r.failure.raw != "" {
		failure = d.json("error", r.failure)
	}
	meta := ext.meta
	if r.meta.set && r.meta.raw != "" {
		meta = d.json("meta", r.meta)
	}
	if job.Meta = notNull(meta); job.Meta == nil {
		job.Meta = json.RawMessage("{}")
	}
	job.Error = d.failure(failure)

	job.Queue = r.queue.text("")
	if job.Name = job.Queue; r.name != r.queue { // They are often the same, and then share memory.
		job.Name = r.name.text("")
	}
	job.Status = r.statusValue()
	job.Priority = parseNumber(r.priority.view("0"))
	job.Attempt, job.MaxAttempts = 1, 3
	if r.attempt.set {
		if n, ok := parseWhole(r.attempt.view("")); ok {
			job.Attempt = n
		} else {
			d.refuse("attempt", "a number")
		}
	}
	if r.maxRetries.set {
		// What is no number allows one run, as in the Node version, where it can come from
		// a limit of Infinity.
		job.MaxAttempts, _ = parseWhole(r.maxRetries.view(""))
	}

	job.Backoff = backoff(ext.backoff)
	if base, set := d.duration("backoff_base", ext.backoffBase); set {
		job.BackoffBase = new(base)
	}
	if limit, set := d.duration("backoff_cap", ext.backoffCap); set {
		job.BackoffCap = new(limit)
	}
	if notNull(ext.backoffJitter) != nil {
		job.BackoffJitter = new(truthy(ext.backoffJitter))
	}
	job.Timeout = 30 * time.Second
	if timeout, set := d.duration("timeout", ext.timeout); set {
		job.Timeout = timeout
	}
	if version, set := d.number("schema_version", ext.schemaVersion); set {
		job.SchemaVersion = new(version)
	}

	job.Cron = d.text("cron", ext.cron)
	job.TenantID = d.text("tenant_id", ext.tenantID)
	job.IdempotencyKey = d.text("idempotency_key", ext.idempotencyKey)
	job.WorkflowID = d.text("workflow_id", ext.workflowID)
	job.StepID = d.text("step_id", ext.stepID)
	job.ParentJobID = d.text("parent_job_id", ext.parentJobID)
	job.TraceID = d.text("trace_id", ext.traceID)
	job.SpanID = d.text("span_id", ext.spanID)

	// An empty run_at field is a retry that no longer waits, and wins too.
	if r.runAt.set {
		job.RunAt = d.time("run_at", r.runAt.view(""), parseRunAt)
	} else {
		job.RunAt = d.packedTime("run_at", ext.runAt)
	}
	job.Deadline = d.packedTime("deadline", ext.deadline)
	job.CreatedAt = d.time("created_at", r.createdAt.view(""), parseTime)
	job.StartedAt = d.time("started_at", r.startedAt.view(""), parseTime)
	job.CompletedAt = d.time("completed_at", r.completedAt.view(""), parseTime)
	return job, d.reason
}

func (r *record) statusValue() exyron.Status {
	switch status := exyron.Status(r.status.raw); {
	case !r.status.set:
		return exyron.StatusPending
	case status == exyron.StatusActive: // Every claimed job, so this one needs no copy.
		return exyron.StatusActive
	}
	return exyron.Status(r.status.text(""))
}

// unpacked holds the values in _ext as JSON. A value that is not there is nil.
type unpacked struct {
	tenantID, idempotencyKey, schemaVersion, backoff, backoffBase, backoffCap []byte
	backoffJitter, timeout, workflowID, stepID, parentJobID, traceID, spanID  []byte
	runAt, cron, deadline, result, failure, meta                              []byte
}

// unpack reads valid JSON. What is not an object has no members.
func unpack(text []byte) (ext unpacked) {
	if text[skipSpace(text, 0)] != '{' {
		return ext
	}
	for name, value := range members(text) {
		switch string(name) {
		case "tenant_id":
			ext.tenantID = value
		case "idempotency_key":
			ext.idempotencyKey = value
		case "schema_version":
			ext.schemaVersion = value
		case "backoff":
			ext.backoff = value
		case "backoff_base":
			ext.backoffBase = value
		case "backoff_cap":
			ext.backoffCap = value
		case "backoff_jitter":
			ext.backoffJitter = value
		case "timeout":
			ext.timeout = value
		case "workflow_id":
			ext.workflowID = value
		case "step_id":
			ext.stepID = value
		case "parent_job_id":
			ext.parentJobID = value
		case "trace_id":
			ext.traceID = value
		case "span_id":
			ext.spanID = value
		case "run_at":
			ext.runAt = value
		case "cron":
			ext.cron = value
		case "deadline":
			ext.deadline = value
		case "result":
			ext.result = value
		case "error":
			ext.failure = value
		case "meta":
			ext.meta = value
		}
	}
	return ext
}

// json returns the bytes of a field that holds JSON, or nil if it is empty or broken.
func (d *reader) json(name string, f field) []byte {
	if name == "_ext" && f.raw == "" {
		return nil
	}
	text := f.bytes()
	if !valid(text) {
		d.refuse(name, "valid JSON")
		return nil
	}
	return text
}

// notNull returns nil for a JSON null, which in most fields means that nothing is set.
func notNull(value []byte) []byte {
	if len(value) == 0 || value[skipSpace(value, 0)] == 'n' {
		return nil
	}
	return value
}

// text reads a text field. A number, true or false reads as its text, which is what
// the SQL stores make of it.
func (d *reader) text(name string, value []byte) *string {
	if value = notNull(value); value == nil {
		return nil
	}
	switch value[0] {
	case '"':
		return new(unquote(value))
	case '{', '[':
		d.refuse(name, "text")
		return nil
	}
	return new(string(value))
}

// number reads a number, and reports whether there is one. Text, true and false become
// one as Number(value) makes it in JavaScript.
func (d *reader) number(name string, value []byte) (f float64, set bool) {
	if value = notNull(value); value == nil {
		return 0, false
	}
	switch value[0] {
	case '"':
		return parseNumber(unquote(value)), true
	case 't':
		return 1, true
	case 'f':
		return 0, true
	case '{', '[':
		d.refuse(name, "a number")
		return 0, false
	}
	if len(value) <= 15 { // so few digits are exact
		n, i := int64(0), 0
		for i < len(value) && value[i] >= '0' && value[i] <= '9' {
			n = n*10 + int64(value[i]-'0')
			i++
		}
		if i == len(value) {
			return float64(n), true
		}
	}
	f, _ = strconv.ParseFloat(string(value), 64) // Too large is infinite, as in JavaScript.
	return f, true
}

// duration reads a number of milliseconds, and reports whether there is one.
func (d *reader) duration(name string, value []byte) (time.Duration, bool) {
	ms, set := d.number(name, value)
	if math.IsNaN(ms) {
		d.refuse(name, "a number")
		return 0, false
	}
	return millis.Duration(ms), set
}

// time reads time text. Empty text is no time.
func (d *reader) time(name, text string, parse func(string) (time.Time, error)) time.Time {
	if text == "" {
		return time.Time{}
	}
	t, err := parse(text)
	if err != nil {
		d.refuse(name, "a time")
	}
	return t
}

func (d *reader) packedTime(name string, value []byte) time.Time {
	text := d.text(name, value)
	if text == nil {
		return time.Time{}
	}
	return d.time(name, *text, parseTime)
}

// failure reads the error of a job.
func (d *reader) failure(value []byte) *exyron.JobError {
	if value = notNull(value); value == nil {
		return nil
	}
	if value[skipSpace(value, 0)] != '{' {
		d.refuse("error", "a JSON object")
		return nil
	}
	failure := &exyron.JobError{}
	for name, value := range members(value) {
		switch string(name) {
		case "message":
			failure.Message = ""
			if message := d.text("error message", value); message != nil {
				failure.Message = *message
			}
		case "code":
			failure.Code = d.text("error code", value)
		case "stack":
			failure.Stack = d.text("error stack", value)
		case "category":
			failure.Category = d.text("error category", value)
		case "retryable":
			failure.Retryable = truthy(value)
		}
	}
	return failure
}

// backoff reads the kind of backoff. All that is not known is exponential.
func backoff(value []byte) exyron.Backoff {
	if bytes.IndexByte(value, '\\') >= 0 { // JSON has more than one way to write a text.
		value = appendText(nil, value)
	}
	switch string(value) {
	case `"fixed"`:
		return exyron.BackoffFixed
	case `"linear"`:
		return exyron.BackoffLinear
	}
	return exyron.BackoffExponential
}

// truthy reports what Boolean(value) gives in JavaScript.
func truthy(value []byte) bool {
	switch value[0] {
	case 'n', 'f':
		return false
	case '"':
		return len(value) > 2
	case 't', '{', '[':
		return true
	}
	f, _ := strconv.ParseFloat(string(value), 64) // Too large is infinite, and so true.
	return f != 0
}

// unquote returns what a valid JSON string means.
func unquote(value []byte) string {
	return string(appendText(nil, value[1:len(value)-1]))
}
