// Package nodejson writes values as JSON in the way of the Node version: without the escapes for
// HTML that json.Marshal adds.
package nodejson

import (
	"bytes"
	"encoding/json"
	"sync"
)

// keptBelow is how much room a buffer may have to be kept for the next value.
const keptBelow = 64 << 10

// writer is a buffer and the encoder that writes to it.
type writer struct {
	text    bytes.Buffer
	encoder *json.Encoder
}

// writers has those that are not in use. A new buffer and a new encoder for each value cost
// several allocations. Nothing of what they hold is seen outside of Append.
var writers = sync.Pool{New: func() any { //nolint:gochecknoglobals // see above
	w := &writer{}
	w.encoder = json.NewEncoder(&w.text)
	w.encoder.SetEscapeHTML(false)
	return w
}}

// Append adds the JSON of value to text and returns the longer text.
func Append(text []byte, value any) ([]byte, error) {
	w, _ := writers.Get().(*writer)
	w.text.Reset()
	if err := w.encoder.Encode(value); err != nil {
		return text, err // This writer is not used again, whatever its encoder remembers.
	}
	text = append(text, bytes.TrimSuffix(w.text.Bytes(), []byte("\n"))...)
	if w.text.Cap() < keptBelow {
		writers.Put(w)
	}
	return text, nil
}
