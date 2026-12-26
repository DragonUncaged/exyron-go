package ulid

import (
	"strings"
	"sync"
	"testing"
	"time"
)

func TestEncode(t *testing.T) {
	ones := [10]byte{255, 255, 255, 255, 255, 255, 255, 255, 255, 255}
	for _, c := range []struct {
		milliseconds int64
		random       [10]byte
		want         string
	}{
		{0, [10]byte{}, "00000000000000000000000000"},
		{1<<48 - 1, ones, "7ZZZZZZZZZZZZZZZZZZZZZZZZZ"}, // the largest there is
		{1469918176385, [10]byte{}, "01ARYZ6S410000000000000000"},
		{1469918176385, [10]byte{0, 0, 0, 0, 0, 0, 0, 0, 0, 1}, "01ARYZ6S410000000000000001"},
		{1469918176385, [10]byte{0x08}, "01ARYZ6S411000000000000000"},
	} {
		if got := encode(c.milliseconds, c.random); got != c.want {
			t.Errorf("encode(%d, %x) is %s, want %s", c.milliseconds, c.random, got, c.want)
		}
	}
}

func TestNewStartsWithTheTime(t *testing.T) {
	before := encode(time.Now().UnixMilli(), [10]byte{})[:10]
	id := New()
	after := encode(time.Now().UnixMilli(), [10]byte{})[:10]
	if id[:10] < before || id[:10] > after {
		t.Errorf("%s was made between %s and %s", id, before, after)
	}
}

func TestNewIsUniqueAcrossGoroutines(t *testing.T) {
	const workers, each = 8, 2000
	var all sync.Map
	var group sync.WaitGroup
	for range workers {
		group.Go(func() {
			for range each {
				id := New()
				if len(id) != length || strings.Trim(id, alphabet) != "" {
					t.Errorf("%q is not a ULID", id)
				}
				if _, twice := all.LoadOrStore(id, true); twice {
					t.Errorf("%s was made twice", id)
				}
			}
		})
	}
	group.Wait()
}
