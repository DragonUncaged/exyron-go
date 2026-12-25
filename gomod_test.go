package exyron_test

import (
	"os"
	"strings"
	"testing"
)

// A library's requirements raise the versions its users get, so the root module
// has none. Code that needs a driver goes into a module of its own.
func TestRootModuleHasNoRequirements(t *testing.T) {
	data, err := os.ReadFile("go.mod")
	if err != nil {
		t.Fatal(err)
	}
	for line := range strings.Lines(string(data)) {
		if strings.HasPrefix(strings.TrimSpace(line), "require") {
			t.Errorf("go.mod has a requirement: %s", strings.TrimSpace(line))
		}
	}
}
