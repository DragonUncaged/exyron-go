// Command specsync renews the copy of the storage format in spec/ and its
// manifest. Run it from the root of this repository with the path to the Node
// project:
//
//	go run ./internal/specsync <path>
//
// It copies the commit that is checked out there, and refuses to run while that
// project has uncommitted changes under spec/.
package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"os/exec"
	"path"
	"slices"
	"strings"
)

func main() {
	if len(os.Args) != 2 {
		fmt.Fprintln(os.Stderr, "usage: go run ./internal/specsync <path to the Node project>")
		os.Exit(2)
	}
	commit, err := sync(context.Background(), os.Args[1], "spec")
	if err != nil {
		fmt.Fprintln(os.Stderr, "specsync:", err)
		os.Exit(1)
	}
	fmt.Println("spec/ is now the copy of commit", commit)
}

// copied returns the patterns of the files that are copied, relative to spec/.
func copied() []string {
	return []string{"FORMAT.md", "VERSION", "lua/*.lua", "sql/*.sql", "vectors/*.json"}
}

// sync makes the folder target a copy of the format in the Git project source,
// and returns the commit it copied. It writes nothing until it has read all of it.
func sync(ctx context.Context, source, target string) (string, error) {
	changes, err := git(ctx, source, "status", "--porcelain", "--untracked-files=all", "--", ":/spec")
	if err != nil {
		return "", err
	}
	if len(changes) > 0 {
		return "", fmt.Errorf("%s has uncommitted changes under spec/:\n%s", source, changes)
	}
	head, err := git(ctx, source, "rev-parse", "HEAD")
	if err != nil {
		return "", err
	}
	commit := strings.TrimSpace(string(head))
	files, err := readCommit(ctx, source, commit)
	if err != nil {
		return "", err
	}
	return commit, write(target, commit, files)
}

// readCommit returns the files to copy, by their path in spec/.
func readCommit(ctx context.Context, source, commit string) (map[string][]byte, error) {
	list, err := git(ctx, source, "ls-tree", "-r", "-z", "--full-tree", "--name-only", commit, "--", "spec/")
	if err != nil {
		return nil, err
	}
	// The files keep the notice of the project they come from.
	from := map[string]string{"LICENSE": "LICENSE"}
	for _, pattern := range copied() {
		found := false
		for full := range strings.SplitSeq(string(list), "\x00") {
			name := strings.TrimPrefix(full, "spec/")
			if ok, err := path.Match(pattern, name); err != nil {
				return nil, err
			} else if ok {
				from[name] = full
				found = true
			}
		}
		if !found {
			return nil, fmt.Errorf("commit %s has no spec/%s", commit, pattern)
		}
	}
	files := map[string][]byte{}
	for name, full := range from {
		if files[name], err = git(ctx, source, "cat-file", "blob", commit+":"+full); err != nil {
			return nil, err
		}
	}
	return files, nil
}

// write puts files and their manifest into the folder target, and removes the
// copied files that the source no longer has.
func write(target, commit string, files map[string][]byte) (err error) {
	root, err := os.OpenRoot(target)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, root.Close()) }()

	for _, pattern := range copied() {
		old, err := fs.Glob(root.FS(), pattern)
		if err != nil {
			return err
		}
		for _, name := range old {
			if _, keep := files[name]; keep {
				continue
			}
			if err := root.Remove(name); err != nil {
				return err
			}
		}
	}

	manifest := fmt.Appendf(nil, "commit %s\n", commit)
	for _, name := range slices.Sorted(maps.Keys(files)) {
		if err := root.MkdirAll(path.Dir(name), 0o755); err != nil {
			return err
		}
		if err := root.WriteFile(name, files[name], 0o644); err != nil {
			return err
		}
		manifest = fmt.Appendf(manifest, "%x  %s\n", sha256.Sum256(files[name]), name)
	}
	return root.WriteFile("MANIFEST", manifest, 0o644)
}

// git runs a Git command in dir and returns what it prints.
func git(ctx context.Context, dir string, args ...string) ([]byte, error) {
	//nolint:gosec // The program is fixed, and the path is the one its user gave.
	cmd := exec.CommandContext(ctx, "git", append([]string{"-C", dir}, args...)...)
	// Inside a Git hook, variables such as GIT_DIR name another repository.
	cmd.Env = slices.DeleteFunc(os.Environ(), func(entry string) bool {
		return strings.HasPrefix(entry, "GIT_")
	})
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("git %s in %s: %w: %s", args[0], dir, err, bytes.TrimSpace(stderr.Bytes()))
	}
	return out, nil
}
