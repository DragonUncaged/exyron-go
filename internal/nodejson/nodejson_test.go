package nodejson_test

import (
	"bytes"
	"encoding/json"
	"strings"
	"sync"
	"testing"

	"github.com/DragonUncaged/exyron-go/internal/nodejson"
)

// fresh returns what Append has to add: the text of an encoder of its own that does not escape
// HTML, without the end of the line.
func fresh(t *testing.T, value any) string {
	t.Helper()
	var text bytes.Buffer
	encoder := json.NewEncoder(&text)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(value); err != nil {
		t.Fatal(err)
	}
	return strings.TrimSuffix(text.String(), "\n")
}

func TestAppend(t *testing.T) {
	type nested struct {
		Text string          `json:"text"`
		Raw  json.RawMessage `json:"raw"`
		List []int           `json:"list,omitempty"`
	}
	long := strings.Repeat("a <b> & c \u2028", 20_000) // more than the room of a buffer that is kept
	for _, value := range []any{
		nil,
		true,
		1.5,
		"",
		"<a href=\"x\">&</a>",
		"line\u2028and\u2029paragraph",
		"\x00\x7f\xff",
		[]string{"a", "b"},
		map[string]any{"b": 1, "a": []any{nil}},
		nested{Text: "<>&", Raw: json.RawMessage(` { "a" : "<" } `)},
		&nested{List: []int{1, 2}},
		long,
		"short, after a long one",
	} {
		want := fresh(t, value)
		got, err := nodejson.Append(nil, value)
		if err != nil || string(got) != want {
			t.Errorf("Append(nil, %.40v) = %.80q, %v, want %.80q", value, got, err, want)
		}
		got, err = nodejson.Append([]byte("before "), value)
		if err != nil || string(got) != "before "+want {
			t.Errorf("Append(before, %.40v) = %.80q, %v, want it after the text", value, got, err)
		}
	}
	if got := fresh(t, "<"); got != `"<"` {
		t.Errorf("this test compares with %s, which has an escape for HTML", got)
	}
}

// What Append returns is not changed by the next call.
func TestAppendReturnsMemoryOfItsOwn(t *testing.T) {
	first, err := nodejson.Append(nil, "first")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := nodejson.Append(nil, "second"); err != nil {
		t.Fatal(err)
	}
	if string(first) != `"first"` {
		t.Errorf("the first text is now %s", first)
	}
}

func TestAppendAfterAnError(t *testing.T) {
	for _, value := range []any{
		make(chan int),
		struct {
			Text string
			Bad  func()
		}{Text: "written before the error"},
		json.RawMessage(`{"not": JSON`),
	} {
		text, err := nodejson.Append([]byte("kept"), value)
		if err == nil || string(text) != "kept" {
			t.Errorf("Append(%T) = %q, %v, want the text as it was and an error", value, text, err)
		}
		for range 10 {
			if got, err := nodejson.Append(nil, "fine"); err != nil || string(got) != `"fine"` {
				t.Fatalf("after the error, Append = %q, %v", got, err)
			}
		}
	}
}

func TestAppendFromManyGoroutines(t *testing.T) {
	var group sync.WaitGroup
	for i := range 8 {
		group.Go(func() {
			value := strings.Repeat(string(rune('a'+i)), 100*(i+1))
			for range 1000 {
				got, err := nodejson.Append(nil, value)
				if err != nil || string(got) != `"`+value+`"` {
					t.Errorf("goroutine %d got %.40q, %v", i, got, err)
					return
				}
			}
		})
	}
	group.Wait()
}
