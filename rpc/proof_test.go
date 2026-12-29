package rpc

import (
	"flag"
	"testing"
)

// TestMain makes every test say that it ran. It is here for one push only.
func TestMain(m *testing.M) {
	_ = flag.Set("test.v", "true")
	m.Run()
}

// TestShowWhatRan fails on purpose, so that the log of the push has the output of all tests.
func TestShowWhatRan(t *testing.T) {
	t.Fatal("this test fails on purpose: the lines above and below say which tests ran")
}
