// Package work is what the measuring program and the Go worker have in common. The Node worker,
// nodeworker/main.mjs, has the same in its own language.
package work

import (
	"crypto/sha256"
	"encoding/hex"

	"golang.org/x/sys/unix"
)

// Name is the name of all jobs, and of the queue they wait in.
const Name = "work"

// Kind says what a worker does with each job.
type Kind string

const (
	// Nothing does nothing and has no result.
	Nothing Kind = "nothing"
	// Hash hashes a block of 1 MB and returns the hash.
	Hash Kind = "hash"
	// Clock notes how long ago the job was added, and has no result.
	Clock Kind = "clock"
)

// Payload is the input of every job.
type Payload struct {
	To string `json:"to"`
	// At is when the job was added, by Now. It is zero where nobody looks at it.
	At int64 `json:"at"`
}

// Report is what a worker prints when it has stopped.
type Report struct {
	// Ran is how many times the handler was called.
	Ran int64 `json:"ran"`
	// Waits has the nanoseconds from adding each job to its start, in the order of the starts.
	Waits []int64 `json:"waits"`
}

// Block returns the 1,048,576 bytes that are hashed.
func Block() []byte {
	block := make([]byte, 1<<20)
	for i := range block {
		block[i] = byte(i % 251)
	}
	return block
}

// HashOf does the work of a Hash job.
func HashOf(block []byte) string {
	sum := sha256.Sum256(block)
	return hex.EncodeToString(sum[:])
}

// Now returns the nanoseconds of a clock that all programs of a machine share on Linux, where
// process.hrtime of Node reads the same one.
func Now() (int64, error) {
	var now unix.Timespec
	err := unix.ClockGettime(unix.CLOCK_MONOTONIC, &now)
	return now.Nano(), err
}
