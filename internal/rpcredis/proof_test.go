package rpcredis

import (
	"flag"
	"os"
	"runtime"
	"strings"
	"testing"
)

// This file is temporary. It makes the log of one run list every test of this package, to show
// that they ran on Redis there and were not skipped. Go prints the tests of a package only if
// one of them failed, so one fails on purpose, with one of the two versions of Go.

func TestMain(m *testing.M) {
	_ = flag.Set("test.v", "true")
	os.Exit(m.Run())
}

func TestProofThatTheTestsRan(t *testing.T) {
	if strings.HasPrefix(runtime.Version(), "go1.27") {
		t.Fatal("this failure is deliberate: with it the log lists every test of this package")
	}
}
