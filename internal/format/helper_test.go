package format

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	exyron "github.com/DragonUncaged/exyron-go"
)

// describe returns every field of a job as text, so that two jobs can be compared and
// the difference can be read. NaN equals NaN here, and JSON is compared byte for byte.
func describe(job *exyron.Job) string {
	if job == nil {
		return "no job"
	}
	var text strings.Builder
	var add func(prefix string, v reflect.Value)
	add = func(prefix string, v reflect.Value) {
		for i := range v.NumField() {
			name, value := prefix+v.Type().Field(i).Name, v.Field(i)
			if value.Kind() == reflect.Pointer {
				if value.IsNil() {
					continue
				}
				value = value.Elem()
			}
			switch x := value.Interface().(type) {
			case exyron.JobError:
				add(name+".", value)
			case time.Time:
				if !x.IsZero() {
					fmt.Fprintf(&text, "%s: %s\n", name, x.Format(time.RFC3339Nano))
				}
			case json.RawMessage:
				if x != nil {
					fmt.Fprintf(&text, "%s: %s\n", name, x)
				}
			default:
				fmt.Fprintf(&text, "%s: %#v\n", name, x)
			}
		}
	}
	add("", reflect.ValueOf(*job))
	return text.String()
}

// claimData returns the data that a script gives for a claimed job: the hash with its
// old values, and then the new ones.
func claimData(t testing.TB, hash map[string]string) string {
	t.Helper()
	before := []string{"status", "pending", "started_at", "", "completion_token", ""}
	after := []string{}
	for name, value := range hash {
		if slices.Contains([]string{"status", "started_at", "completion_token"}, name) {
			after = append(after, name, value)
		} else {
			before = append(before, name, value)
		}
	}
	return luaList(t, append(before, after...))
}

// luaList returns the list as the JSON encoder in Redis writes it, which puts a
// backslash before each slash.
func luaList(t testing.TB, list []string) string {
	t.Helper()
	var text bytes.Buffer
	encoder := json.NewEncoder(&text)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(list); err != nil {
		t.Fatal(err)
	}
	return strings.TrimSpace(strings.ReplaceAll(text.String(), "/", `\/`))
}

func hashOf(t testing.TB, fields []string) map[string]string {
	t.Helper()
	hash := map[string]string{}
	for pair := range slices.Chunk(fields, 2) {
		if _, twice := hash[pair[0]]; twice {
			t.Fatalf("field %s is there twice", pair[0])
		}
		hash[pair[0]] = pair[1]
	}
	return hash
}

func claimOne(t testing.TB, id, data string) (*exyron.Job, error) {
	t.Helper()
	claims, err := DecodeClaims([]string{id, "token", data})
	if err != nil || len(claims) != 1 || claims[0].ID != id || claims[0].Token != "token" {
		t.Fatalf("DecodeClaims returned %v, %v", claims, err)
	}
	return claims[0].Job, claims[0].Err
}

// vector is a case of spec/vectors/jobs.json.
type vector struct {
	Name  string
	Job   map[string]any
	Steps []struct {
		Do string
	}
	Stored struct {
		Redis map[string]string
	}
	Read map[string]any
}

func vectors(t testing.TB) []vector {
	t.Helper()
	data, err := os.ReadFile("../../spec/vectors/jobs.json")
	if err != nil {
		t.Fatal(err)
	}
	var cases []vector
	if err := json.Unmarshal(data, &cases); err != nil {
		t.Fatal(err)
	}
	if len(cases) == 0 {
		t.Fatal("jobs.json has no cases")
	}
	return cases
}
