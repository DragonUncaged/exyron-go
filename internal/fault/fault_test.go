package fault_test

import (
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/DragonUncaged/exyron-go/internal/fault"
)

func TestNew(t *testing.T) {
	kind := errors.New("invalid job")
	cause := &fs.PathError{Op: "read", Path: "a.png", Err: fs.ErrNotExist}
	for want, err := range map[string]error{
		"invalid job: it is nil":                                 fault.New(kind, "it is nil"),
		`invalid job: job "%d" has 3 faults`:                     fault.New(kind, "job %q has %d faults", "%d", 3),
		"invalid job: no input: read a.png: file does not exist": fault.New(kind, "no input: %w", cause),
	} {
		if err.Error() != want {
			t.Errorf("the text is %q, want %q", err, want)
		}
		if !errors.Is(err, kind) {
			t.Errorf("%q does not match its kind", err)
		}
		found, ok := errors.AsType[*fs.PathError](err)
		if caused := strings.Contains(want, "a.png"); ok != caused || errors.Is(err, fs.ErrNotExist) != caused || (ok && found != cause) {
			t.Errorf("the cause of %q is %v", err, found)
		}
	}
}

// Each of these has a wrong format. The last two are in functions that pass their format on.
const wrongFormats = `package exyron

import "github.com/DragonUncaged/exyron-go/internal/fault"

func wrongFormats(j *Job, s *settings) {
	_ = fault.New(ErrInvalidJob, "a number: %d", "text")
	_ = fault.New(ErrInvalidJob, "nothing for %q")
	_ = j.invalid("has %d", "text")
	s.refuse("the option %d", "text")
}
`

func TestVetChecksTheFormats(t *testing.T) {
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	source, overlay := filepath.Join(dir, "wrong.go"), filepath.Join(dir, "overlay.json")
	// The file is in the root package only for this one command.
	files, err := json.Marshal(map[string]any{"Replace": map[string]string{filepath.Join(root, "wrong_formats.go"): source}})
	if err != nil {
		t.Fatal(err)
	}
	for name, text := range map[string]string{source: wrongFormats, overlay: string(files)} {
		if err := os.WriteFile(name, []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	vet := exec.CommandContext(t.Context(), "go", "vet", "-overlay", overlay, ".") //nolint:gosec // The path is the one from above.
	vet.Dir = root
	output, err := vet.CombinedOutput()
	if err == nil {
		t.Error("vet finds nothing")
	}
	for _, line := range []string{"wrong.go:6:", "wrong.go:7:", "wrong.go:8:", "wrong.go:9:"} {
		if !strings.Contains(string(output), line) {
			t.Errorf("vet does not report %s it says:\n%s", line, output)
		}
	}
}
