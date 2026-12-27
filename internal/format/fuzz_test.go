package format

import (
	"bytes"
	"encoding/json"
	"math"
	"strings"
	"testing"
	"time"

	exyron "github.com/DragonUncaged/exyron-go"
	"github.com/DragonUncaged/exyron-go/internal/millis"
)

// awkward returns claims that are broken or unusual, by what is wrong with them.
func awkward() map[string]string {
	list := func(pairs string) string { return `["id","a","payload","1"` + pairs + `]` }
	ext := func(object string) string {
		quoted, _ := json.Marshal(object) // Text always has a JSON form.
		return list(`,"_ext",` + string(quoted))
	}
	return map[string]string{
		"nothing":                     "",
		"an empty list":               "[]",
		"an object":                   "{}",
		"not closed":                  `["id","a"`,
		"a comma at the end":          `["id","a",]`,
		"text after the end":          list("") + "x",
		"a name without a value":      `["id","a","payload"]`,
		"a number in the list":        `["id","a","payload",1]`,
		"null in the list":            `["id",null]`,
		"a list in the list":          `["id",["a"]]`,
		"spaces":                      " [ \"id\" ,\t\"a\" ,\r\n\"payload\" , \"1\" ] ",
		"another id":                  `["id","b","payload","1"]`,
		"no id":                       `["payload","1"]`,
		"no payload":                  `["id","a"]`,
		"a payload of nothing":        `["id","a","payload",""]`,
		"a payload that is cut":       `["id","a","payload","{\"to\":"]`,
		"a payload with spaces":       `["id","a","payload"," {\"a\" : [ 1 , 2 ] } "]`,
		"a payload with bad numbers":  `["id","a","payload","[01,1.,.5,+1,1e]"]`,
		"a payload with good numbers": `["id","a","payload","[0,-0,0.5,1E+5,-1e-5]"]`,
		"a string that is cut":        `["id","a`,
		"no comma in the list":        `["id" "a"]`,
		"a bad code":                  `["id","\u00g0"]`,
		"a code in capitals":          `["id","\u004A","id","a","payload","1"]`,
		"payload 1 that is broken":    `["id","a","payload","{\"a\" 1}"]`,
		"payload 2 that is broken":    `["id","a","payload","{\"a\":1 "]`,
		"payload 3 that is broken":    `["id","a","payload","{1:2}"]`,
		"payload 4 that is broken":    `["id","a","payload","[1 2]"]`,
		"payload 5 that is broken":    `["id","a","payload","[tru]"]`,
		"payload 6 that is broken":    `["id","a","payload","-"]`,
		"payload 7 that is broken":    `["id","a","payload","1."]`,
		"payload 8 that is broken":    `["id","a","payload","1e"]`,
		"payload 9 that is broken":    `["id","a","payload","+1"]`,
		"a payload with a bad escape": `["id","a","payload","\"\\x\""]`,
		"a payload with a raw tab":    `["id","a","payload","\"\t\""]`,
		"a name twice":                `["id","b","payload","x","id","a","payload","2"]`,
		"a name with an escape":       `["\u0069d","a","p\u0061yload","1"]`,
		"a name in capitals":          `["ID","b","id","a","payload","1","_EXT","x"]`,
		"surrogates":                  `["id","a","payload","\"\ud83d\ude00\ud83d\"","name","\ud83dx\ude00\ud83d\u0041\ud83d\n"]`,
		"bytes that are not UTF-8":    "[\"id\",\"a\",\"payload\",\"\\\"\xff\xfe\\\"\",\"name\",\"\xe2\x82x\"]",
		"control characters":          `["id","a","payload","1","name","\u0000\u001f\u007f\b\f\n\r\t\/\\\""]`,
		"a raw control character":     "[\"id\",\"a\x01\"]",
		"an escape that is cut":       `["id","a\`,
		"a code that is cut":          `["id","\u00`,
		"numbers as text":             list(`,"attempt"," +2.5","max_retries","-3x","priority","1e3"`),
		"a priority with a fraction":  list(`,"priority","-1.5"`),
		"numbers that are none":       list(`,"max_retries","Infinity","priority","high"`),
		"an attempt that is none":     list(`,"attempt","many"`),
		"an unknown status":           list(`,"status","new"`),
		"times":                       list(`,"created_at","2026-01-02T03:04:05Z","started_at","2026-01-02T03:04:05.6789+01:00","run_at","1767323220000"`),
		"far years":                   list(`,"created_at","+275760-09-13T00:00:00.000Z","started_at","-000001-02-28T00:00:00.000Z"`),
		"a time that is none":         list(`,"created_at","soon"`),
		"a time beyond the last":      list(`,"run_at","8640000000000001"`),
		"a time of many digits":       list(`,"run_at","99999999999999999999"`),
		"a time before 1970":          list(`,"run_at","-86400000"`),
		"a time before the first":     list(`,"run_at","-8640000000000001"`),
		"a minus without a time":      list(`,"run_at","-"`),
		"empty run_at":                list(`,"run_at","","_ext","{\"run_at\":\"2026-01-02T03:04:05.000Z\"}"`),
		"empty fields":                list(`,"result","","error","","meta","","_ext",""`),
		"fields that are null":        list(`,"result","null","error"," null","meta","null"`),
		"a broken result":             list(`,"result","{"`),
		"a broken error":              list(`,"error","{"`),
		"an error that is text":       list(`,"error","\"boom\""`),
		"an error with odd values":    list(`,"error","{\"message\":null,\"code\":5,\"stack\":\"\",\"category\":true,\"retryable\":1,\"more\":[]}"`),
		"an error with a list":        list(`,"error","{\"message\":[]}"`),
		"a broken meta":               list(`,"meta","{"`),
		"a broken _ext":               ext(`{"timeout":`),
		"two values in _ext":          ext(`{} {}`),
		"_ext is a list":              ext(` ["timeout",5]`),
		"_ext is null":                ext(`null`),
		"_ext in capitals":            ext(`{"TIMEOUT":5,"timeout":7}`),
		"_ext with names twice":       ext(`{"timeout":5,"timeout":null,"meta":{"a":1},"meta":{"b":2}}`),
		"_ext with escaped names":     ext(`{"t\u0069meout":5}`),
		"_ext with escaped fixed":     ext(`{"backoff":"f\u0069xed"}`),
		"_ext with escaped linear":    ext(`{"backoff":"\u006c\u0069near"}`),
		"_ext with a longer backoff":  ext(`{"backoff":"\"fixed\""}`),
		"_ext with a listed backoff":  ext(`{"backoff":["f\u0069xed"]}`),
		"_ext with an escaped zero":   ext(`{"backoff_jitter":"\u0030","timeout":"\u0035"}`),
		"_ext with a flag of no text": ext(`{"backoff_jitter":""}`),
		"an escaped status":           list(`,"status","act\u0069ve"`),
		"an escaped name and queue":   list(`,"queue","mail","name","ma\u0069l"`),
		"an escaped null":             list(`,"result","n\u0075ll"`),
		"an error with escaped names": list(`,"error","{\"mess\\u0061ge\":\"b\\u006fom\",\"retry\\u0061ble\":true}"`),
		"_ext with nulls":             ext(`{"tenant_id":null,"schema_version":null,"backoff_jitter":null,"timeout":null,"meta":null,"result":null,"error":null}`),
		"_ext with fractions":         ext(`{"timeout":0.4,"backoff_base":1.5,"schema_version":1.25}`),
		"_ext with large numbers":     ext(`{"timeout":1e300,"backoff_base":-1e300,"backoff_cap":1e999,"schema_version":123456789012345678}`),
		"_ext with tiny numbers":      ext(`{"timeout":1e-300,"backoff_base":-1e-300,"backoff_cap":-0}`),
		"_ext with other types":       ext(`{"tenant_id":42,"trace_id":false,"timeout":"5000","schema_version":true,"backoff":7,"backoff_jitter":"0"}`),
		"_ext with fixed backoff":     ext(`{"backoff":"fixed","timeout":false}`),
		"run_at as time text":         list(`,"run_at","2026-01-02T03:04:05.000Z"`),
		"_ext with a timeout of text": ext(`{"timeout":"soon"}`),
		"_ext with a list as timeout": ext(`{"timeout":[]}`),
		"_ext with an object as text": ext(`{"tenant_id":{}}`),
		"_ext with a bad time":        ext(`{"run_at":"tomorrow"}`),
		"_ext with a bad deadline":    ext(`{"deadline":5}`),
		"deep lists":                  `["id","a","payload","` + strings.Repeat("[", 50) + strings.Repeat("]", 50) + `"]`,
	}
}

// FuzzDecode checks that the decoder reads each claim as encoding/json does, and never
// panics.
func FuzzDecode(f *testing.F) {
	for _, c := range vectors(f) {
		f.Add(c.Stored.Redis["id"], claimData(f, c.Stored.Redis))
	}
	for _, data := range awkward() {
		f.Add("a", data)
	}
	f.Fuzz(func(t *testing.T, id, data string) {
		job, reason := decodeClaim(id, data)
		wantJob, wantReason := reference(id, data)
		if reason != wantReason {
			t.Fatalf("the reason is %q, but with encoding/json it is %q", reason, wantReason)
		}
		if got, want := describe(job), describe(wantJob); got != want {
			t.Fatalf("the job is\n%s\nbut with encoding/json it is\n%s", got, want)
		}
	})
}

// reference does the work of decodeClaim with encoding/json. It shares only what reads a
// number or a time from plain text.
func reference(id, data string) (*exyron.Job, string) {
	var list []*string
	const notList = "The data of the claim is not a list of names and values"
	if err := json.Unmarshal([]byte(data), &list); err != nil || list == nil || len(list)%2 != 0 {
		return nil, notList
	}
	hash := map[string]string{}
	for i := 0; i < len(list); i += 2 {
		if list[i] == nil || list[i+1] == nil {
			return nil, notList
		}
		hash[*list[i]] = *list[i+1]
	}
	if stored, ok := hash["id"]; !ok || id == "" || stored != id {
		return nil, "The stored id does not match the claimed id"
	}
	if _, ok := hash["payload"]; !ok {
		return nil, "The stored payload is missing"
	}

	reason := ""
	refuse := func(name, problem string) {
		if reason == "" {
			reason = "The stored " + name + " is not " + problem
		}
	}
	for _, name := range []string{"_ext", "payload", "result", "error", "meta"} {
		if text, ok := hash[name]; ok && (text != "" || name == "payload") && !json.Valid([]byte(text)) {
			refuse(name, "valid JSON")
		}
	}
	if reason != "" {
		return nil, reason
	}

	object := func(text string) (object map[string]json.RawMessage, ok bool) {
		err := json.Unmarshal([]byte(text), &object)
		return object, err == nil
	}
	ext, _ := object(hash["_ext"])
	for _, name := range []string{"result", "error", "meta"} {
		if hash[name] != "" {
			delete(ext, name) // A result of null in a field of its own is a result.
		} else if string(ext[name]) != "null" {
			hash[name] = string(ext[name])
		}
	}

	parsed := func(value json.RawMessage) (v any) {
		if value != nil {
			decoder := json.NewDecoder(bytes.NewReader(value))
			decoder.UseNumber()
			if err := decoder.Decode(&v); err != nil {
				panic(err)
			}
		}
		return v
	}
	text := func(name string, value json.RawMessage) *string {
		switch v := parsed(value).(type) {
		case nil:
			return nil
		case string:
			return &v
		case json.Number, bool:
			return new(string(value))
		}
		refuse(name, "text")
		return nil
	}
	float := func(name string) *float64 {
		switch v := parsed(ext[name]).(type) {
		case nil:
			return nil
		case string:
			return new(parseNumber(v))
		case bool:
			return map[bool]*float64{true: new(1.0), false: new(0.0)}[v]
		case json.Number:
			f, _ := v.Float64()
			return &f
		}
		refuse(name, "a number")
		return nil
	}
	duration := func(name string) *time.Duration {
		ms := float(name)
		if ms == nil {
			return nil
		}
		if math.IsNaN(*ms) {
			refuse(name, "a number")
			return nil
		}
		return new(millis.Duration(*ms))
	}
	truth := func(value json.RawMessage) bool {
		switch v := parsed(value).(type) {
		case nil:
			return false
		case bool:
			return v
		case string:
			return v != ""
		case json.Number:
			f, _ := v.Float64()
			return f != 0
		}
		return true
	}
	date := func(name, text string, parse func(string) (time.Time, error)) (at time.Time) {
		if text != "" {
			var err error
			if at, err = parse(text); err != nil {
				refuse(name, "a time")
			}
		}
		return at
	}
	or := func(name, missing string) string {
		if text, ok := hash[name]; ok {
			return text
		}
		return missing
	}

	job := &exyron.Job{
		ID: hash["id"], Queue: hash["queue"], Name: hash["name"], Payload: json.RawMessage(hash["payload"]),
		Status: exyron.Status(or("status", "pending")), Priority: parseNumber(hash["priority"]),
		Backoff: exyron.BackoffExponential, Timeout: 30 * time.Second, Meta: json.RawMessage("{}"),
	}
	if hash["result"] != "" {
		job.Result = json.RawMessage(hash["result"])
	}
	if meta := strings.TrimSpace(hash["meta"]); meta != "" && meta != "null" {
		job.Meta = json.RawMessage(hash["meta"])
	}
	if stored := strings.TrimSpace(hash["error"]); stored != "" && stored != "null" {
		if fields, ok := object(stored); ok {
			job.Error = &exyron.JobError{Retryable: truth(fields["retryable"])}
			// The decoder meets the members in the order of the text, so the reason for two
			// bad ones depends on it.
			decoder := json.NewDecoder(strings.NewReader(stored))
			_, _ = decoder.Token()
			for decoder.More() {
				name, _ := decoder.Token()
				var value json.RawMessage
				if err := decoder.Decode(&value); err != nil {
					panic(err)
				}
				switch name {
				case "message":
					job.Error.Message = ""
					if message := text("error message", value); message != nil {
						job.Error.Message = *message
					}
				case "code":
					job.Error.Code = text("error code", value)
				case "stack":
					job.Error.Stack = text("error stack", value)
				case "category":
					job.Error.Category = text("error category", value)
				}
			}
		} else {
			refuse("error", "a JSON object")
		}
	}
	var ok bool
	if job.Attempt, ok = parseWhole(or("attempt", "1")); !ok {
		refuse("attempt", "a number")
	}
	job.MaxAttempts, _ = parseWhole(or("max_retries", "3"))
	if kind, _ := parsed(ext["backoff"]).(string); kind == "fixed" || kind == "linear" {
		job.Backoff = exyron.Backoff(kind)
	}
	job.BackoffBase = duration("backoff_base")
	job.BackoffCap = duration("backoff_cap")
	if parsed(ext["backoff_jitter"]) != nil {
		job.BackoffJitter = new(truth(ext["backoff_jitter"]))
	}
	if timeout := duration("timeout"); timeout != nil {
		job.Timeout = *timeout
	}
	job.SchemaVersion = float("schema_version")
	job.Cron = text("cron", ext["cron"])
	job.TenantID = text("tenant_id", ext["tenant_id"])
	job.IdempotencyKey = text("idempotency_key", ext["idempotency_key"])
	job.WorkflowID = text("workflow_id", ext["workflow_id"])
	job.StepID = text("step_id", ext["step_id"])
	job.ParentJobID = text("parent_job_id", ext["parent_job_id"])
	job.TraceID = text("trace_id", ext["trace_id"])
	job.SpanID = text("span_id", ext["span_id"])
	packedDate := func(name string) time.Time {
		if at := text(name, ext[name]); at != nil {
			return date(name, *at, parseTime)
		}
		return time.Time{}
	}
	if at, ok := hash["run_at"]; ok {
		job.RunAt = date("run_at", at, parseRunAt)
	} else {
		job.RunAt = packedDate("run_at")
	}
	job.Deadline = packedDate("deadline")
	job.CreatedAt = date("created_at", hash["created_at"], parseTime)
	job.StartedAt = date("started_at", hash["started_at"], parseTime)
	job.CompletedAt = date("completed_at", hash["completed_at"], parseTime)
	if reason != "" {
		return nil, reason
	}
	return job, ""
}

// FuzzRoundTrip checks that a job that was encoded reads as the same job, from its hash
// and from a claim.
func FuzzRoundTrip(f *testing.F) {
	const all = math.MaxUint32
	f.Add("a", "mail", "mail.send", []byte(`{"to":"a"}`), []byte(`{"b":[1]}`), "text", 1.5, int32(7), int64(1), int64(1_767_323_045_678_901_234), uint32(all))
	f.Add("a:b", " ", "n", []byte("null"), []byte("null"), "", 0.0, int32(0), int64(0), int64(0), uint32(0))
	f.Add("\x00\u2028", "j\"\\/<&>", "日本😀", []byte(` [ 1e-7 ] `), []byte(` {} `), "\ufffd\t😀", 1e21, int32(-1), int64(-1), int64(-1), uint32(all))
	f.Add("a", "b", "b", []byte(`"\ud800"`), []byte(`{"a":1,"a":2}`), "\x7f\x1f", 1e300, int32(math.MaxInt32), int64(math.MaxInt64), int64(math.MaxInt64), uint32(all))
	f.Add("a", "b", "c", []byte("1"), []byte("{}"), "fixed", math.Copysign(0, -1), int32(math.MinInt32), int64(math.MinInt64), int64(math.MinInt64), uint32(all))
	f.Add("a", "b", "c", []byte("1"), []byte("{}"), "\xff\xed\xa0\x80", 1.0, int32(1), int64(1), int64(1), uint32(all))
	f.Add("a", "b", "c", []byte("1"), []byte("0"), "linear", 1e-7, int32(10), int64(400_000), int64(999_999), uint32(0x5555))
	f.Add("a", "b", "c", []byte("1"), []byte("{"), "custom", math.NaN(), int32(0), int64(1_500_000), int64(-62_135_596_800), uint32(0xaaaa))
	f.Add("a", "b", "c", []byte("1"), []byte("{}"), "", 2.5, int32(0), int64(0), int64(0), uint32(all))
	f.Fuzz(func(t *testing.T, id, queue, name string, payload, object []byte, text string, number float64, priority int32, n, at int64, set uint32) {
		// Each bit of set says whether one of the fields that may be missing is there.
		has := func() bool {
			bit := set & 1
			set >>= 1
			return bit == 1
		}
		optional := func(value string) *string {
			if has() {
				return &value
			}
			return nil
		}
		job := &exyron.Job{
			ID: id, Queue: queue, Name: name, Payload: payload, Status: exyron.StatusPending, Priority: float64(priority),
			Attempt: int(n), MaxAttempts: int(n >> 1), Backoff: exyron.Backoff(text), Timeout: time.Duration(n),
			Cron: optional(text), TenantID: optional(""), IdempotencyKey: optional(name), WorkflowID: optional(text),
			StepID: optional(id), ParentJobID: optional(id), TraceID: optional(text), SpanID: optional(queue),
		}
		if has() {
			job.BackoffBase = new(time.Duration(at))
		}
		if has() {
			job.BackoffCap = new(time.Duration(-n))
		}
		if has() {
			job.BackoffJitter = new(has())
		}
		if has() {
			job.SchemaVersion = &number
		}
		if has() {
			job.Result = payload
		}
		if has() {
			job.Meta = object
		}
		if has() {
			job.Error = &exyron.JobError{Message: text, Code: optional(""), Stack: optional(text), Category: optional(name), Retryable: has()}
		}
		if has() {
			job.RunAt = time.Unix(0, at)
		}
		if has() {
			job.Deadline = time.UnixMilli(at)
		}
		if job.CreatedAt = time.UnixMilli(at); has() {
			job.CreatedAt = time.Unix(at, n)
		}
		if has() {
			job.Status = exyron.StatusScheduled
		}

		fields, err := Encode(job)
		if refused := job.Validate(); refused != nil {
			if err == nil {
				t.Fatalf("Encode took a job that Validate refuses: %v", refused)
			}
			return
		}
		if err != nil {
			if len(payload) > maxDepth || len(object) > maxDepth { // It can be nested too deep.
				return
			}
			t.Fatal(err)
		}
		want := describe(stored(job))
		hash := hashOf(t, fields)
		if got := describe(compactJSON(Decode(hash))); got != want {
			t.Fatalf("the hash reads as\n%s\nwant\n%s", got, want)
		}
		claimed, err := claimOne(t, id, luaList(t, fields))
		if err != nil {
			t.Fatal(err)
		}
		if got := describe(compactJSON(claimed)); got != want {
			t.Fatalf("the claim reads as\n%s\nwant\n%s", got, want)
		}
	})
}

// stored returns the job as it is expected back: rounded, and with the defaults.
func stored(job *exyron.Job) *exyron.Job {
	want := *job
	whole := func(d time.Duration) time.Duration {
		return millis.Duration(math.Copysign(math.Ceil(math.Abs(millis.Of(d))), float64(d)))
	}
	if want.Backoff != exyron.BackoffFixed && want.Backoff != exyron.BackoffLinear {
		want.Backoff = exyron.BackoffExponential
	}
	want.Timeout = whole(job.Timeout)
	if job.BackoffBase != nil {
		want.BackoffBase = new(whole(*job.BackoffBase))
	}
	if job.BackoffCap != nil {
		want.BackoffCap = new(whole(*job.BackoffCap))
	}
	if v := job.SchemaVersion; v != nil && *v == 0 {
		want.SchemaVersion = new(0.0)
	}
	if string(bytes.TrimSpace(job.Result)) == "null" || len(job.Result) == 0 {
		want.Result = nil
	}
	if len(job.Meta) == 0 {
		want.Meta = json.RawMessage("{}")
	}
	for _, at := range []*time.Time{&want.RunAt, &want.Deadline, &want.CreatedAt} {
		*at = at.UTC().Truncate(time.Millisecond)
	}
	return compactJSON(&want)
}

// compactJSON takes out the spaces that the fields in _ext lose.
func compactJSON(job *exyron.Job) *exyron.Job {
	for _, value := range []*json.RawMessage{&job.Result, &job.Meta} {
		if *value != nil {
			var text bytes.Buffer
			if err := json.Compact(&text, *value); err != nil {
				panic(err)
			}
			*value = text.Bytes()
		}
	}
	return job
}
