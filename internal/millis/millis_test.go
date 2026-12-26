package millis

import (
	"math"
	"testing"
	"time"
)

func TestDuration(t *testing.T) {
	for _, c := range []struct {
		ms   float64
		want time.Duration
	}{
		{0, 0},
		{30_000, 30 * time.Second},
		{0.5, 500 * time.Microsecond},
		{-1.5, -1500 * time.Microsecond},
		{0.1, 100 * time.Microsecond},
		{9_007_199_254, 9_007_199_254 * time.Millisecond},
		{9_223_372_036_853, 9_223_372_036_853 * time.Millisecond},
		{1e-300, 1},
		{-1e-300, -1},
		{1e300, math.MaxInt64},
		{-1e300, math.MinInt64},
		{math.Inf(1), math.MaxInt64},
		{math.Inf(-1), math.MinInt64},
		{math.NaN(), 0},
	} {
		if got := Duration(c.ms); got != c.want {
			t.Errorf("Duration(%v) is %d, want %d", c.ms, got, c.want)
		}
	}
}

func TestOf(t *testing.T) {
	for _, ms := range []float64{0, 1, 0.1, 0.000001, -2.5, 1234.567891, 86_400_000.25, 9_223_372_036_853} {
		if got := Of(Duration(ms)); got != ms {
			t.Errorf("%v comes back as %v", ms, got)
		}
	}
}

func TestWhole(t *testing.T) {
	for d, want := range map[time.Duration]int64{
		0:                        0,
		1:                        1,
		-1:                       -1,
		400 * time.Microsecond:   1,
		time.Millisecond:         1,
		time.Millisecond + 1:     2,
		-1500 * time.Microsecond: -2,
		time.Hour:                3_600_000,
		math.MaxInt64:            9_223_372_036_855,
		math.MinInt64:            -9_223_372_036_855,
	} {
		if got := Whole(d); got != want {
			t.Errorf("Whole(%d) is %d, want %d", d, got, want)
		}
	}
}
