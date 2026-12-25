// Package millis converts between durations and the milliseconds of the storage
// format, which are 64-bit floating point numbers.
package millis

import (
	"math"
	"time"
)

// Of returns d in milliseconds.
func Of(d time.Duration) float64 {
	if d%time.Millisecond == 0 {
		return float64(d / time.Millisecond)
	}
	return float64(d) / float64(time.Millisecond)
}

// Duration returns ms as a duration, to the nanosecond. From 9223372036854 ms on, which
// is 292 years, it is the longest duration there is, and the same below zero. What is
// too short becomes a nanosecond and not zero, since a limit of zero means no limit. NaN
// becomes zero.
func Duration(ms float64) time.Duration {
	const longest = float64(math.MaxInt64 / int64(time.Millisecond))
	switch {
	case math.IsNaN(ms):
		return 0
	case ms >= longest:
		return math.MaxInt64
	case ms <= -longest:
		return math.MinInt64
	}
	whole, fraction := math.Modf(ms)
	d := time.Duration(whole)*time.Millisecond + time.Duration(math.Round(fraction*float64(time.Millisecond)))
	switch {
	case d == 0 && ms > 0:
		return 1
	case d == 0 && ms < 0:
		return -1
	}
	return d
}

// Whole returns d in whole milliseconds, rounded away from zero, so that a short
// limit does not turn into no limit.
func Whole(d time.Duration) int64 {
	ms := int64(d / time.Millisecond)
	switch rest := d % time.Millisecond; {
	case rest > 0:
		ms++
	case rest < 0:
		ms--
	}
	return ms
}
