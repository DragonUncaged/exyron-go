package format

import (
	"encoding/json"
	"fmt"
	"maps"
	"math"
	"reflect"
	"testing"
	"time"

	exyron "github.com/DragonUncaged/exyron-go"
	"github.com/DragonUncaged/exyron-go/internal/millis"
)

// Every case of jobs.json runs here for Redis. Two parts of the file wait for code that
// does not exist yet: stored.postgres and stored.sqlite, which are the rows of stores
// that are not written, and the steps after a job is added, which are the work of the
// scripts. What those steps leave behind is read here all the same.

// inGo changes the one value that Go cannot give back: the backoffCap of "times above 32 bits".
// It is 2^53-1 milliseconds, but a time.Duration ends at 292 years, so it reads as the longest
// one there is. The value is only replaced if it is exactly that number.
func inGo(fields map[string]any, name string, longest float64) {
	if fields[name] == float64(1<<53-1) {
		fields[name] = longest
	}
}

// written names the fields that the scripts write after a job was encoded.
func written(step string) []string {
	claim := []string{"status", "started_at", "completion_token"}
	switch step {
	case "enqueue":
		return []string{"_arrival"}
	case "schedule":
		return []string{"run_at", "_scheduled_member"}
	case "promote":
		return []string{"status", "_arrival", "_scheduled_member"}
	case "claim":
		return claim
	case "complete":
		return []string{"status", "completed_at", "result"}
	case "retry":
		return []string{"status", "attempt", "error", "run_at", "_arrival", "_scheduled_member", "_nack"}
	case "dead", "fail":
		return []string{"status", "error", "_nack"}
	case "return":
		return append(claim, "attempt")
	case "update":
		return []string{"result", "error", "meta"}
	}
	return nil
}

func TestEncodeVectors(t *testing.T) {
	for _, c := range vectors(t) {
		t.Run(c.Name, func(t *testing.T) {
			fields, err := Encode(jobOf(t, c.Job))
			if err != nil {
				t.Fatal(err)
			}
			got, want := hashOf(t, fields), maps.Clone(c.Stored.Redis)
			for _, step := range c.Steps {
				names := written(step.Do)
				if names == nil {
					t.Fatalf("the step %q is not known", step.Do)
				}
				for _, name := range names {
					delete(want, name)
					if step.Do != "enqueue" && step.Do != "schedule" { // Encode must not write those.
						delete(got, name)
					}
				}
			}
			for name := range want {
				if name == "payload" || name == "_ext" {
					parsed := value(t, want[name])
					if ext, ok := parsed.(map[string]any); ok && name == "_ext" {
						inGo(ext, "backoff_cap", float64(millis.Whole(math.MaxInt64)))
					}
					if !reflect.DeepEqual(value(t, got[name]), parsed) {
						t.Errorf("%s is %s, want %s", name, got[name], want[name])
					}
				} else if text, ok := got[name]; !ok || text != want[name] {
					t.Errorf("%s is %q, want %q", name, text, want[name])
				}
				delete(got, name)
			}
			if len(got) > 0 {
				t.Errorf("there are fields that the Node version does not write: %q", got)
			}
		})
	}
}

func TestDecodeVectors(t *testing.T) {
	for _, c := range vectors(t) {
		t.Run(c.Name, func(t *testing.T) {
			inGo(c.Read, "backoffCap", millis.Of(math.MaxInt64))
			if got := vectorOf(t, Decode(c.Stored.Redis)); !reflect.DeepEqual(got, c.Read) {
				t.Errorf("the hash reads as\n%v\nwant\n%v", got, c.Read)
			}
			claimed, err := claimOne(t, c.Stored.Redis["id"], claimData(t, c.Stored.Redis))
			if err != nil {
				t.Fatal(err)
			}
			if got := vectorOf(t, claimed); !reflect.DeepEqual(got, c.Read) {
				t.Errorf("the claim reads as\n%v\nwant\n%v", got, c.Read)
			}
		})
	}
}

func value(t *testing.T, text string) (v any) {
	t.Helper()
	if err := json.Unmarshal([]byte(text), &v); err != nil {
		t.Fatalf("%q: %v", text, err)
	}
	return v
}

// jobOf returns the job that a vector describes with the names of the Node fields.
func jobOf(t *testing.T, vector map[string]any) *exyron.Job {
	t.Helper()
	raw := func(v any) json.RawMessage {
		data, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		return data
	}
	date := func(v any) time.Time {
		parsed, err := time.Parse(time.RFC3339, v.(string))
		if err != nil {
			t.Fatal(err)
		}
		return parsed
	}
	text := func(v any) *string { return new(v.(string)) }
	duration := func(v any) *time.Duration { return new(millis.Duration(v.(float64))) }

	job := &exyron.Job{}
	for name, v := range vector {
		switch name {
		case "id":
			job.ID = v.(string)
		case "queue":
			job.Queue = v.(string)
		case "name":
			job.Name = v.(string)
		case "payload":
			job.Payload = raw(v)
		case "status":
			job.Status = exyron.Status(v.(string))
		case "priority":
			job.Priority = v.(float64)
		case "attempt":
			job.Attempt = int(v.(float64))
		case "maxRetries":
			job.MaxAttempts = int(v.(float64))
		case "backoff":
			job.Backoff = exyron.Backoff(v.(string))
		case "backoffBase":
			job.BackoffBase = duration(v)
		case "backoffCap":
			job.BackoffCap = duration(v)
		case "backoffJitter":
			job.BackoffJitter = new(v.(bool))
		case "timeout":
			job.Timeout = *duration(v)
		case "runAt":
			job.RunAt = date(v)
		case "deadline":
			job.Deadline = date(v)
		case "cron":
			job.Cron = text(v)
		case "result":
			job.Result = raw(v)
		case "error":
			if err := json.Unmarshal(raw(v), &job.Error); err != nil {
				t.Fatal(err)
			}
		case "meta":
			job.Meta = raw(v)
		case "schemaVersion":
			job.SchemaVersion = new(v.(float64))
		case "tenantId":
			job.TenantID = text(v)
		case "idempotencyKey":
			job.IdempotencyKey = text(v)
		case "workflowId":
			job.WorkflowID = text(v)
		case "stepId":
			job.StepID = text(v)
		case "parentJobId":
			job.ParentJobID = text(v)
		case "traceId":
			job.TraceID = text(v)
		case "spanId":
			job.SpanID = text(v)
		case "createdAt":
			job.CreatedAt = date(v)
		case "startedAt":
			job.StartedAt = date(v)
		case "completedAt":
			job.CompletedAt = date(v)
		default:
			t.Fatalf("the field %q is not known", name)
		}
	}
	return job
}

// vectorOf is the reverse of jobOf.
func vectorOf(t *testing.T, job *exyron.Job) map[string]any {
	t.Helper()
	vector := map[string]any{
		"id": job.ID, "queue": job.Queue, "name": job.Name, "status": string(job.Status),
		"payload": value(t, string(job.Payload)), "meta": value(t, string(job.Meta)),
		"priority": job.Priority, "attempt": float64(job.Attempt), "maxRetries": float64(job.MaxAttempts),
		"backoff": string(job.Backoff), "timeout": millis.Of(job.Timeout),
	}
	for name, d := range map[string]*time.Duration{"backoffBase": job.BackoffBase, "backoffCap": job.BackoffCap} {
		if d != nil {
			vector[name] = millis.Of(*d)
		}
	}
	for name, text := range map[string]*string{
		"cron": job.Cron, "tenantId": job.TenantID, "idempotencyKey": job.IdempotencyKey,
		"workflowId": job.WorkflowID, "stepId": job.StepID, "parentJobId": job.ParentJobID,
		"traceId": job.TraceID, "spanId": job.SpanID,
	} {
		if text != nil {
			vector[name] = *text
		}
	}
	for name, at := range map[string]time.Time{
		"runAt": job.RunAt, "deadline": job.Deadline, "createdAt": job.CreatedAt,
		"startedAt": job.StartedAt, "completedAt": job.CompletedAt,
	} {
		if !at.IsZero() {
			vector[name] = fmt.Sprintf("%s.%03dZ", at.Format("2006-01-02T15:04:05"), at.Nanosecond()/1e6)
		}
	}
	if job.BackoffJitter != nil {
		vector["backoffJitter"] = *job.BackoffJitter
	}
	if job.SchemaVersion != nil {
		vector["schemaVersion"] = *job.SchemaVersion
	}
	if job.Result != nil {
		vector["result"] = value(t, string(job.Result))
	}
	if job.Error != nil {
		data, err := json.Marshal(job.Error)
		if err != nil {
			t.Fatal(err)
		}
		vector["error"] = value(t, string(data))
	}
	return vector
}
