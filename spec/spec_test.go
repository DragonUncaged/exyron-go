package spec_test

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io/fs"
	"os"
	"path"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/DragonUncaged/exyron-go/spec"
)

func read(t *testing.T, name string) string {
	t.Helper()
	data, err := fs.ReadFile(os.DirFS("."), name)
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

// manifest returns the SHA-256 that MANIFEST lists for each file.
func manifest(t *testing.T) map[string]string {
	t.Helper()
	first, rest, _ := strings.Cut(read(t, "MANIFEST"), "\n")
	if !regexp.MustCompile(`^commit [0-9a-f]{40}$`).MatchString(first) {
		t.Fatalf("MANIFEST starts with %q, want the source commit", first)
	}
	sums := map[string]string{}
	for line := range strings.Lines(rest) {
		sum, name, ok := strings.Cut(strings.TrimSuffix(line, "\n"), "  ")
		if !ok {
			t.Fatalf("MANIFEST has the line %q, want a SHA-256 and a file", line)
		}
		sums[name] = sum
	}
	return sums
}

func TestFilesMatchManifest(t *testing.T) {
	want := manifest(t)
	err := fs.WalkDir(os.DirFS("."), ".", func(name string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() || name == "MANIFEST" || path.Ext(name) == ".go" {
			return err
		}
		sum, listed := want[name]
		delete(want, name)
		got := sha256.Sum256([]byte(read(t, name)))
		switch {
		case !listed:
			t.Errorf("%s was added: it is not in MANIFEST", name)
		case sum != hex.EncodeToString(got[:]):
			t.Errorf("%s was changed: its SHA-256 is not the one in MANIFEST", name)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	for name := range want {
		t.Errorf("%s is missing: it is in MANIFEST", name)
	}
}

func TestVersionIsKnown(t *testing.T) {
	got := strings.TrimSpace(read(t, "VERSION"))
	if want := fmt.Sprintf("%d.%d", spec.Major, spec.Minor); got != want {
		t.Errorf("VERSION is %s, but this code knows %s", got, want)
	}
}

// In FORMAT.md, each script has a heading of its own under "Redis scripts".
func TestScriptsMatchFormat(t *testing.T) {
	_, section, found := strings.Cut(read(t, "FORMAT.md"), "\n## Redis scripts\n")
	if !found {
		t.Fatal(`FORMAT.md has no section "Redis scripts"`)
	}
	section, _, _ = strings.Cut(section, "\n## ")

	var named []string
	for _, heading := range regexp.MustCompile(`(?m)^### (.+)$`).FindAllStringSubmatch(section, -1) {
		name := heading[1]
		named = append(named, name)
		text, err := spec.Script(name)
		if err != nil {
			t.Errorf("FORMAT.md names a script that is not there: %v", err)
		} else if text != read(t, "lua/"+name+".lua") {
			t.Errorf("Script(%q) differs from its file", name)
		}
	}

	files, err := fs.Glob(os.DirFS("lua"), "*.lua")
	if err != nil {
		t.Fatal(err)
	}
	for _, file := range files {
		if name := strings.TrimSuffix(file, ".lua"); !slices.Contains(named, name) {
			t.Errorf("lua/%s is not named in FORMAT.md", file)
		}
	}
}

// A new file of vectors fails here until there are tests that use it. Those that read the files
// below run every case, and name the ones that they leave out.
func TestVectorFilesAreUsed(t *testing.T) {
	used := []string{
		"backoff.json",  // internal/engine
		"failures.json", // internal/engine
		"jobs.json",     // internal/format and memstore
	}
	files, err := fs.Glob(os.DirFS("vectors"), "*")
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(files, used) {
		t.Errorf("vectors/ holds %q, but the tests use %q", files, used)
	}
}

func TestSchemas(t *testing.T) {
	if spec.PostgresSchema() != read(t, "sql/postgres.sql") {
		t.Error("PostgresSchema differs from sql/postgres.sql")
	}
	if spec.SQLiteSchema() != read(t, "sql/sqlite.sql") {
		t.Error("SQLiteSchema differs from sql/sqlite.sql")
	}
}
