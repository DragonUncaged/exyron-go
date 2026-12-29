package rpc

import (
	"flag"
	"os"
	"testing"
)

// This file is here for one run of the checks and is taken out again. The checks run the tests
// without -v, and print what a package wrote only if a test of it failed. So this makes the
// tests say what they do, and fails one, for the log of that one run to show every test and what
// TestCostOfWaiting measured.

func TestMain(m *testing.M) {
	_ = flag.Set("test.v", "true")
	os.Exit(m.Run())
}

func TestThatFailsForTheLogOfOneRun(t *testing.T) {
	t.Error("this test fails on purpose, once, so that the log of the run shows every test of the package")
}
