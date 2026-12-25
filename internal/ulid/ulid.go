// Package ulid makes job ids. A ULID is 26 characters: a time in milliseconds and
// then 80 random bits, see https://github.com/ulid/spec.
//
// Nothing here reads an id, because an id from a store may have any form.
package ulid

import (
	"crypto/rand"
	"encoding/binary"
	"time"
)

const (
	alphabet = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"
	length   = 26
)

// New returns a new id. It is safe for concurrent use. Ids that are made in the same
// millisecond have no order.
func New() string {
	var random [10]byte
	_, _ = rand.Read(random[:]) // It never returns an error.
	return encode(time.Now().UnixMilli(), random)
}

func encode(milliseconds int64, random [10]byte) string {
	high := uint64(milliseconds)<<16 | uint64(binary.BigEndian.Uint16(random[:2])) //nolint:gosec // 48 bits last until the year 10889.
	low := binary.BigEndian.Uint64(random[2:])
	var id [length]byte
	for i := length - 1; i >= 0; i-- {
		id[i] = alphabet[low&31]
		low = low>>5 | high<<59
		high >>= 5
	}
	return string(id[:])
}
