package main

import (
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func put(t *testing.T, dir, name, text string) {
	t.Helper()
	file := filepath.Join(dir, name)
	if err := os.MkdirAll(filepath.Dir(file), 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(file, []byte(text), 0o600); err != nil {
		t.Fatal(err)
	}
}

func commitAll(t *testing.T, dir string) {
	t.Helper()
	for _, args := range [][]string{
		{"add", "--all"},
		{"-c", "user.name=test", "-c", "user.email=test@example.com", "-c", "commit.gpgsign=false", "commit", "-m", "test"},
	} {
		if _, err := git(t.Context(), dir, args...); err != nil {
			t.Fatal(err)
		}
	}
}

// newSource returns a Git project with a small storage format in it.
func newSource(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	if _, err := git(t.Context(), dir, "init"); err != nil {
		t.Fatal(err)
	}
	for name, text := range map[string]string{
		"LICENSE":               "licence\n",
		"spec/FORMAT.md":        "format\n",
		"spec/VERSION":          "1.0\n",
		"spec/build.mjs":        "not copied\n",
		"spec/src/one.lua":      "not copied\n",
		"spec/lua/one.lua":      "\nreturn 1\n",
		"spec/sql/sqlite.sql":   "SELECT 1;\n",
		"spec/vectors/one.json": "{}\n",
	} {
		put(t, dir, name, text)
	}
	commitAll(t, dir)
	return dir
}

func TestSyncCopiesTheCommit(t *testing.T) {
	source, target := newSource(t), t.TempDir()
	put(t, target, "spec.go", "package spec\n")
	put(t, target, "lua/gone.lua", "return 0\n")

	commit, err := sync(t.Context(), source, target)
	if err != nil {
		t.Fatal(err)
	}

	got := map[string]string{}
	files := os.DirFS(target)
	err = fs.WalkDir(files, ".", func(name string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}
		data, err := fs.ReadFile(files, name)
		got[name] = string(data)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(got["MANIFEST"], "commit "+commit+"\n") || strings.Count(got["MANIFEST"], "\n") != 7 {
		t.Errorf("MANIFEST does not hold the commit and six files:\n%s", got["MANIFEST"])
	}
	delete(got, "MANIFEST")
	want := map[string]string{
		"spec.go":          "package spec\n",
		"LICENSE":          "licence\n",
		"FORMAT.md":        "format\n",
		"VERSION":          "1.0\n",
		"lua/one.lua":      "\nreturn 1\n",
		"sql/sqlite.sql":   "SELECT 1;\n",
		"vectors/one.json": "{}\n",
	}
	if !maps.Equal(got, want) {
		t.Errorf("the copy holds %q, want %q", got, want)
	}
}

func TestSyncRefusesUncommittedChanges(t *testing.T) {
	for name, file := range map[string]string{"changed": "spec/VERSION", "added": "spec/lua/two.lua"} {
		t.Run(name, func(t *testing.T) {
			source, target := newSource(t), t.TempDir()
			put(t, source, file, "new\n")

			_, err := sync(t.Context(), source, target)
			if err == nil || !strings.Contains(err.Error(), "uncommitted changes") {
				t.Errorf("sync returned %v, want a refusal", err)
			}
			if entries, _ := os.ReadDir(target); len(entries) > 0 {
				t.Errorf("sync wrote %d entries after refusing", len(entries))
			}
		})
	}
}
