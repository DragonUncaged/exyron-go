package format

import (
	"encoding/json"
	"errors"
	"math"
	"strconv"
	"strings"
	"testing"
	"time"

	exyron "github.com/DragonUncaged/exyron-go"
)

func TestFormatTime(t *testing.T) {
	zone := time.FixedZone("", 2*60*60)
	for want, at := range map[string]time.Time{
		"":                            {},
		"2026-01-02T03:04:05.000Z":    time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC),
		"2026-01-02T03:04:05.670Z":    time.Date(2026, 1, 2, 5, 4, 5, 670_000_000, zone),
		"2026-01-02T03:04:05.678Z":    time.Date(2026, 1, 2, 3, 4, 5, 678_999_999, time.UTC),
		"1969-12-31T23:59:59.999Z":    time.Unix(0, -1),
		"0000-02-29T00:00:00.000Z":    time.Date(0, 2, 29, 0, 0, 0, 0, time.UTC),
		"+010000-01-01T00:00:00.000Z": time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC),
		"+275760-09-13T00:00:00.000Z": time.UnixMilli(lastTime),
		"-271821-04-20T00:00:00.000Z": time.UnixMilli(-lastTime),
		"-000001-12-31T00:00:00.000Z": time.Date(-1, 12, 31, 0, 0, 0, 0, time.UTC),
	} {
		if got := formatTime(at); got != want {
			t.Errorf("%v is written as %q, want %q", at, got, want)
		}
		if want == "" {
			continue
		}
		back, err := parseTime(want)
		if err != nil || back.UnixMilli() != at.UnixMilli() || back.Location() != time.UTC {
			t.Errorf("%q reads as %v, %v", want, back, err)
		}
	}
}

func TestParseTimeRefuses(t *testing.T) {
	for _, text := range []string{
		"now", "2026-01-02", "2026-13-02T03:04:05.000Z", "1767323045678",
		"+275760-09-13T00:00:00.001Z", "-271821-04-19T23:59:59.999Z", "+abcdef-01-01T00:00:00.000Z", "+2026-01-02",
	} {
		if at, err := parseTime(text); err == nil {
			t.Errorf("%q reads as %v", text, at)
		}
	}
}

// The Node version hands out a job that was due before 1970, so it must be read here too.
func TestDecodeRunAt(t *testing.T) {
	for text, want := range map[string]time.Time{
		"1767323045678":               time.UnixMilli(1_767_323_045_678),
		"0":                           time.UnixMilli(0),
		"-1":                          time.UnixMilli(-1),
		"-86400000":                   time.Date(1969, 12, 31, 0, 0, 0, 0, time.UTC),
		"8640000000000000":            time.UnixMilli(lastTime),
		"-8640000000000000":           time.UnixMilli(-lastTime),
		"1969-12-31T23:59:59.999Z":    time.UnixMilli(-1),
		"-000001-12-31T00:00:00.000Z": time.Date(-1, 12, 31, 0, 0, 0, 0, time.UTC),
	} {
		job, err := claimOne(t, "a", luaList(t, []string{"id", "a", "payload", "1", "run_at", text}))
		if err != nil {
			t.Errorf("%q: %v", text, err)
			continue
		}
		hash := Decode(map[string]string{"id": "a", "run_at": text})
		if !job.RunAt.Equal(want) || !hash.RunAt.Equal(want) || job.RunAt.Location() != time.UTC {
			t.Errorf("%q reads as %v from a claim and %v from the hash, want %v", text, job.RunAt, hash.RunAt, want)
		}
	}
}

// The texts are those of String(f) in Node 22.
func TestNumbers(t *testing.T) {
	for want, f := range map[string]float64{
		"0": math.Copysign(0, -1), "-3": -3, "1.5": 1.5, "0.1": 0.1,
		"9007199254740991": 1<<53 - 1, "100000000000000000000": 1e20, "1e+21": 1e21, "-1.5e+300": -1.5e300,
		"0.000001": 1e-6, "1e-7": 1e-7, "1.25e-9": 1.25e-9, "1e-10": 1e-10, "5e-324": 5e-324,
	} {
		if got := formatNumber(f); got != want {
			t.Errorf("%g is written as %q, want %q", f, got, want)
		}
		if got := parseNumber(want); got != f {
			t.Errorf("%q reads as %v, want %v", want, got, f)
		}
	}
	for text, want := range map[string]float64{"": 0, "\t5\n": 5, "+5": 5, ".5": 0.5, "5.": 5, "1E3": 1000, "1e999": math.Inf(1), "Infinity": math.Inf(1), "+Infinity": math.Inf(1), "-Infinity": math.Inf(-1)} {
		if got := parseNumber(text); got != want {
			t.Errorf("%q reads as %v, want %v", text, got, want)
		}
	}
	for _, text := range []string{"high", "NaN", "inf", "infinity", "nan", "1_000", "0x1p4", "1 2", "--1", "."} {
		if got := parseNumber(text); !math.IsNaN(got) {
			t.Errorf("%q reads as %v, want NaN", text, got)
		}
	}
}

// No writer stores such a priority any more, but a store that was filled before can hold one.
func TestDecodeReadsAFractionalPriority(t *testing.T) {
	hash := map[string]string{"id": "a", "payload": "1", "priority": "1.5"}
	claimed, err := claimOne(t, "a", claimData(t, hash))
	if err != nil {
		t.Fatal(err)
	}
	if read := Decode(hash); claimed.Priority != 1.5 || read.Priority != 1.5 {
		t.Errorf("1.5 reads as %v from a claim and %v from the hash", claimed.Priority, read.Priority)
	}
}

func TestParseWhole(t *testing.T) {
	for text, want := range map[string]int{
		"3": 3, "2.5": 2, "-2.5": -2, "+7": 7, "\t8\n": 8, "1e-7": 1, "1e+21": 1, "007": 7, "5runs": 5,
		"99999999999999999999": math.MaxInt,
	} {
		if got, ok := parseWhole(text); !ok || got != want {
			t.Errorf("%q reads as %d, %v, want %d", text, got, ok, want)
		}
	}
	for _, text := range []string{"", "-", "NaN", "Infinity", ".5"} {
		if got, ok := parseWhole(text); ok {
			t.Errorf("%q reads as %d", text, got)
		}
	}
}

func TestEncodeRoundsDurationsAwayFromZero(t *testing.T) {
	job := exyron.NewJob("mail", json.RawMessage("1"))
	job.Timeout = 400 * time.Microsecond // It must not become 0, which is no limit.
	job.BackoffBase = new(1500 * time.Microsecond)
	fields, err := Encode(job)
	if err != nil {
		t.Fatal(err)
	}
	if ext := hashOf(t, fields)["_ext"]; ext != `{"backoff":"exponential","backoff_base":2,"timeout":1,"meta":{}}` {
		t.Errorf("_ext is %s", ext)
	}
}

func TestEncodeLeavesOutAResultOfNull(t *testing.T) {
	job := exyron.NewJob("mail", json.RawMessage("1"))
	job.Result = json.RawMessage(" null ")
	fields, err := Encode(job)
	if err != nil {
		t.Fatal(err)
	}
	if ext := hashOf(t, fields)["_ext"]; ext != `{"backoff":"exponential","timeout":30000,"meta":{}}` {
		t.Errorf("_ext is %s", ext)
	}
}

func TestEncodeRefuses(t *testing.T) {
	job := exyron.NewJob("lock", json.RawMessage("1"))
	if fields, err := Encode(job); !errors.Is(err, exyron.ErrInvalidQueue) || fields != nil {
		t.Errorf("Encode returned %q, %v", fields, err)
	}
}

// The object that is _ext adds a level to what is packed into it.
func TestEncodeRefusesWhatCannotBeRead(t *testing.T) {
	nested := func(depth int) json.RawMessage {
		return json.RawMessage(strings.Repeat(`{"a":`, depth-1) + "{}" + strings.Repeat("}", depth-1))
	}
	for name, set := range map[string]func(*exyron.Job, json.RawMessage){
		"meta":   func(j *exyron.Job, value json.RawMessage) { j.Meta = value },
		"result": func(j *exyron.Job, value json.RawMessage) { j.Result = value },
	} {
		t.Run(name, func(t *testing.T) {
			job := exyron.NewJob("mail", json.RawMessage("1"))
			set(job, nested(maxDepth))
			if fields, err := Encode(job); !errors.Is(err, exyron.ErrInvalidJob) || fields != nil {
				t.Errorf("%d levels: Encode returned %d values and %v, want ErrInvalidJob", maxDepth, len(fields), err)
			}
			set(job, nested(maxDepth-1))
			fields, err := Encode(job)
			if err != nil {
				t.Fatal(err)
			}
			got, err := claimOne(t, job.ID, luaList(t, fields))
			if err != nil {
				t.Fatal(err)
			}
			if string(got.Meta) != string(job.Meta) && name == "meta" || string(got.Result) != string(job.Result) {
				t.Errorf("%d levels do not come back", maxDepth-1)
			}
		})
	}
}

// The first five reasons are the texts of the Node version.
func TestReasons(t *testing.T) {
	claims := awkward()
	for name, want := range map[string]string{
		"another id":                  "The stored id does not match the claimed id",
		"no payload":                  "The stored payload is missing",
		"a payload that is cut":       "The stored payload is not valid JSON",
		"a broken _ext":               "The stored _ext is not valid JSON",
		"a broken error":              "The stored error is not valid JSON",
		"not closed":                  "The data of the claim is not a list of names and values",
		"an attempt that is none":     "The stored attempt is not a number",
		"a time that is none":         "The stored created_at is not a time",
		"a time beyond the last":      "The stored run_at is not a time",
		"a time before the first":     "The stored run_at is not a time",
		"a minus without a time":      "The stored run_at is not a time",
		"an error that is text":       "The stored error is not a JSON object",
		"_ext with a timeout of text": "The stored timeout is not a number",
		"_ext with an object as text": "The stored tenant_id is not text",
	} {
		data, ok := claims[name]
		if !ok {
			t.Fatalf("there is no claim with %s", name)
		}
		job, err := claimOne(t, "a", data)
		broken, ok := errors.AsType[*RecordError](err)
		if !ok || job != nil || broken.ID != "a" || broken.Reason != want {
			t.Errorf("%s: got %v, %v, want %q", name, job, err, want)
		} else if !strings.Contains(err.Error(), `"a"`) || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: the error does not name the job and the reason: %v", name, err)
		}
	}
}

func TestDecodeClaimsKeepsTheNeighbours(t *testing.T) {
	good := `["id","a","payload","1"]`
	claims, err := DecodeClaims([]string{"a", "t1", good, "b", "t2", `["id",`, "c", "t3", good, "a", "t4", good})
	if err != nil || len(claims) != 4 {
		t.Fatalf("got %v, %v", claims, err)
	}
	for i, broken := range []bool{false, true, true, false} {
		if (claims[i].Err != nil) != broken || (claims[i].Job == nil) != broken {
			t.Errorf("claim %d is %+v", i, claims[i])
		}
	}
	if claims[1].ID != "b" || claims[1].Token != "t2" {
		t.Errorf("the broken claim is %+v, want its id and token", claims[1])
	}

	if claims, err := DecodeClaims(nil); err != nil || len(claims) != 0 {
		t.Errorf("an empty reply gives %v, %v", claims, err)
	}
	if claims, err := DecodeClaims([]string{"a", "t1", good, "b"}); err == nil || len(claims) != 1 || claims[0].Err != nil {
		t.Errorf("a reply that is cut gives %v, %v", claims, err)
	}
}

func TestDecodeReadsABrokenHash(t *testing.T) {
	job := Decode(map[string]string{
		"id": "a", "payload": "{", "_ext": "{", "result": "{", "error": "5", "meta": "[", "attempt": "x", "created_at": "x",
	})
	want := &exyron.Job{
		ID: "a", Status: exyron.StatusPending, Attempt: 1, MaxAttempts: 3,
		Backoff: exyron.BackoffExponential, Timeout: 30 * time.Second, Meta: json.RawMessage("{}"),
	}
	if got, want := describe(job), describe(want); got != want {
		t.Errorf("it reads as\n%s\nwant\n%s", got, want)
	}
}

func TestDepthLimit(t *testing.T) {
	for depth, want := range map[int]bool{maxDepth: true, maxDepth + 1: false} {
		text := []byte(strings.Repeat("[", depth) + strings.Repeat("]", depth))
		if valid(text) != want || json.Valid(text) != want {
			t.Errorf("%d lists: %v here, %v in encoding/json, want %v", depth, valid(text), json.Valid(text), want)
		}
	}
}

func ordinaryClaim(t testing.TB) (id, data string) {
	t.Helper()
	c := vectors(t)[0]
	hash := c.Stored.Redis
	hash["status"], hash["started_at"], hash["completion_token"] = "active", "2026-01-02T03:05:00.000Z", "token"
	return hash["id"], claimData(t, hash)
}

func TestDecodeAllocations(t *testing.T) {
	const most = 6
	id, data := ordinaryClaim(t)
	got := testing.AllocsPerRun(1000, func() {
		if _, reason := decodeClaim(id, data); reason != "" {
			t.Fatal(reason)
		}
	})
	if got > most {
		t.Errorf("a claimed job takes %v allocations, the limit is %d", got, most)
	}
}

// decodePlainly reads a claim the ordinary way, for the benchmark to compare with. It
// leaves out the fields that this claim does not have.
func decodePlainly(_, data string) (*exyron.Job, string) {
	var list []string
	if err := json.Unmarshal([]byte(data), &list); err != nil {
		return nil, err.Error()
	}
	hash := make(map[string]string, len(list)/2)
	for i := 0; i+1 < len(list); i += 2 {
		hash[list[i]] = list[i+1]
	}
	var ext packed
	if err := json.Unmarshal([]byte(hash["_ext"]), &ext); err != nil {
		return nil, err.Error()
	}
	job := &exyron.Job{
		ID: hash["id"], Queue: hash["queue"], Name: hash["name"], Payload: json.RawMessage(hash["payload"]),
		Status: exyron.Status(hash["status"]), Backoff: ext.Backoff, Timeout: time.Duration(ext.Timeout) * time.Millisecond, Meta: ext.Meta,
	}
	if !json.Valid(job.Payload) {
		return nil, "the payload is not valid"
	}
	var errs [5]error
	job.Priority, errs[0] = strconv.ParseFloat(hash["priority"], 64)
	job.Attempt, errs[1] = strconv.Atoi(hash["attempt"])
	job.MaxAttempts, errs[2] = strconv.Atoi(hash["max_retries"])
	job.CreatedAt, errs[3] = time.Parse(time.RFC3339, hash["created_at"])
	job.StartedAt, errs[4] = time.Parse(time.RFC3339, hash["started_at"])
	if err := errors.Join(errs[:]...); err != nil {
		return nil, err.Error()
	}
	return job, ""
}

func BenchmarkDecode(b *testing.B) {
	id, data := ordinaryClaim(b)
	for name, decode := range map[string]func(id, data string) (*exyron.Job, string){
		"exyron": decodeClaim, "encoding-json": decodePlainly,
	} {
		b.Run(name, func(b *testing.B) {
			job, reason := decode(id, data)
			if want, _ := decodeClaim(id, data); reason != "" || describe(job) != describe(want) {
				b.Fatalf("the job is\n%s%s\nwant\n%s", describe(job), reason, describe(want))
			}
			b.ReportAllocs()
			for b.Loop() {
				decode(id, data)
			}
		})
	}
}
