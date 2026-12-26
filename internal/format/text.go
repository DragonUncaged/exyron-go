package format

import (
	"errors"
	"math"
	"strconv"
	"strings"
	"time"
)

// timeLayout is UTC with exactly three decimals. SQLite compares times as text, so
// the zeros that time.RFC3339Nano drops must stay.
const timeLayout = "2006-01-02T15:04:05.000Z"

// lastTime is the last millisecond that a JavaScript Date can hold.
const lastTime = 8_640_000_000_000_000

// formatTime returns t as time text, or empty text for the zero time. It cuts what is
// below a millisecond.
func formatTime(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	t = t.UTC()
	if year := t.Year(); year < 0 || year > 9999 {
		// JavaScript writes such years with a sign and six digits.
		sign := "+"
		if year < 0 {
			sign, year = "-", -year
		}
		digits := strconv.Itoa(year)
		return sign + strings.Repeat("0", 6-len(digits)) + digits + t.Format(timeLayout[len("2006"):])
	}
	return t.Format(timeLayout)
}

var errTime = errors.New("not a time")

// parseTime reads time text.
func parseTime(text string) (time.Time, error) {
	shift := 0 // in years
	if len(text) > 7 && (text[0] == '+' || text[0] == '-') {
		n, err := strconv.Atoi(text[:7])
		if err != nil {
			return time.Time{}, errTime
		}
		// time.Parse takes four digits. The calendar repeats every 400 years, so it can
		// read the year at the same place in the first 400.
		first := ((n % 400) + 400) % 400
		shift = n - first
		text = "0" + strconv.Itoa(1000 + first)[1:] + text[7:]
	}
	t, err := time.Parse(time.RFC3339Nano, text)
	if err != nil {
		return time.Time{}, errTime
	}
	if shift != 0 {
		t = t.AddDate(shift, 0, 0)
	}
	return checkTime(t.UTC().Truncate(time.Millisecond))
}

// parseRunAt reads the run_at field. It holds milliseconds if it is all digits, with a
// minus in front if the time is before 1970.
func parseRunAt(text string) (time.Time, error) {
	digits := strings.TrimPrefix(text, "-")
	for i := range len(digits) {
		if digits[i] < '0' || digits[i] > '9' {
			return parseTime(text)
		}
	}
	ms, err := strconv.ParseInt(text, 10, 64)
	if err != nil {
		return time.Time{}, errTime
	}
	return checkTime(time.UnixMilli(ms).UTC())
}

func checkTime(t time.Time) (time.Time, error) {
	if ms := t.UnixMilli(); ms < -lastTime || ms > lastTime {
		return time.Time{}, errTime
	}
	return t, nil
}

// number is a JSON number, written as JavaScript writes it.
type number float64

// MarshalJSON implements json.Marshaler. The number must be finite.
func (n number) MarshalJSON() ([]byte, error) { return []byte(formatNumber(float64(n))), nil }

// formatNumber returns a finite f as the text that String(f) gives in JavaScript.
func formatNumber(f float64) string {
	switch size := math.Abs(f); {
	case f == 0:
		return "0" // also for the negative zero
	case size >= 1e-6 && size < 1e21:
		return strconv.FormatFloat(f, 'f', -1, 64)
	}
	// Go pads the exponent to two digits: 1e-07.
	text := strconv.FormatFloat(f, 'e', -1, 64)
	if n := len(text); text[n-2] == '0' && (text[n-3] == '-' || text[n-3] == '+') {
		return text[:n-2] + text[n-1:]
	}
	return text
}

// parseNumber returns what Number(text) gives in JavaScript for decimal text: empty
// text is zero, and what is no number is NaN.
func parseNumber(text string) float64 {
	switch text = strings.TrimSpace(text); text {
	case "":
		return 0
	case "Infinity", "+Infinity":
		return math.Inf(1)
	case "-Infinity":
		return math.Inf(-1)
	}
	// strconv also takes words, underscores and hexadecimal fractions.
	if strings.Trim(text, "0123456789+-.eE") != "" {
		return math.NaN()
	}
	f, err := strconv.ParseFloat(text, 64)
	if err != nil && !errors.Is(err, strconv.ErrRange) {
		return math.NaN()
	}
	return f
}

// parseWhole reads a whole number like parseInt(text, 10) in JavaScript, which stops at
// the first character that is not a digit: a retry leaves "2.5" where an attempt of
// 1.5 was. It reports false if there is no digit to start with.
func parseWhole(text string) (int, bool) {
	text = strings.TrimSpace(text)
	end := 0
	if end < len(text) && (text[end] == '+' || text[end] == '-') {
		end++
	}
	for end < len(text) && text[end] >= '0' && text[end] <= '9' {
		end++
	}
	n, err := strconv.Atoi(text[:end])
	return n, err == nil || errors.Is(err, strconv.ErrRange)
}
