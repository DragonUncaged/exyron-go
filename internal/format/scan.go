package format

import (
	"iter"
	"unicode/utf16"
	"unicode/utf8"
)

// This file reads JSON without building anything from it. It accepts the same text as
// encoding/json, which the fuzz test checks.

// maxDepth is how many objects and lists may be inside each other, as in encoding/json.
const maxDepth = 10_000

// skipSpace returns the index of the first byte at or after i that is not a space.
func skipSpace[T string | []byte](text T, i int) int {
	for i < len(text) && (text[i] == ' ' || text[i] == '\n' || text[i] == '\r' || text[i] == '\t') {
		i++
	}
	return i
}

// skipString returns the index after the string that starts at i, or -1 if there is no
// valid one. plain is true if the string stands for itself: ASCII without escapes.
func skipString[T string | []byte](text T, i int) (end int, plain bool) {
	if i >= len(text) || text[i] != '"' {
		return -1, false
	}
	plain = true
	for i++; i < len(text); i++ {
		switch c := text[i]; {
		case c == '"':
			return i + 1, plain
		case c < ' ':
			return -1, false
		case c >= utf8.RuneSelf:
			plain = false
		case c == '\\':
			plain = false
			if i++; i >= len(text) {
				return -1, false
			}
			switch text[i] {
			case '"', '\\', '/', 'b', 'f', 'n', 'r', 't':
			case 'u':
				if hex4(text, i+1) < 0 {
					return -1, false
				}
				i += 4
			default:
				return -1, false
			}
		}
	}
	return -1, false
}

// hex4 returns the value of the four hexadecimal digits at i, or -1.
func hex4[T string | []byte](text T, i int) rune {
	if i+4 > len(text) {
		return -1
	}
	var r rune
	for _, c := range []byte(text[i : i+4]) {
		switch {
		case c >= '0' && c <= '9':
			c -= '0'
		case c >= 'a' && c <= 'f':
			c -= 'a' - 10
		case c >= 'A' && c <= 'F':
			c -= 'A' - 10
		default:
			return -1
		}
		r = r<<4 | rune(c)
	}
	return r
}

// appendText appends what a valid string means to dst. raw is the string without its
// quotes. What is not UTF-8 becomes the replacement character, byte by byte, and so
// does half of a surrogate pair.
func appendText[T string | []byte](dst []byte, raw T) []byte {
	for i := 0; i < len(raw); {
		start, end := len(dst), i
		for end < len(raw) && raw[end] != '\\' {
			end++
		}
		dst = append(dst, raw[i:end]...)
		if !utf8.Valid(dst[start:]) {
			dst = append(dst[:start], string([]rune(string(raw[i:end])))...)
		}
		if i = end; i == len(raw) {
			break
		}
		c := raw[i+1]
		i += 2
		switch c {
		case 'b':
			c = '\b'
		case 'f':
			c = '\f'
		case 'n':
			c = '\n'
		case 'r':
			c = '\r'
		case 't':
			c = '\t'
		case 'u':
			r := hex4(raw, i)
			i += 4
			if utf16.IsSurrogate(r) {
				second := rune(-1)
				if i+1 < len(raw) && raw[i] == '\\' && raw[i+1] == 'u' {
					second = hex4(raw, i+2)
				}
				if r = utf16.DecodeRune(r, second); r != utf8.RuneError {
					i += 6
				}
			}
			dst = utf8.AppendRune(dst, r)
			continue
		}
		dst = append(dst, c)
	}
	return dst
}

// valid reports whether text is one JSON value.
func valid(text []byte) bool {
	end := skipValue(text, skipSpace(text, 0), 0)
	return end >= 0 && skipSpace(text, end) == len(text)
}

// skipValue returns the index after the JSON value that starts at i, or -1 if there is
// no valid one.
func skipValue(text []byte, i, depth int) int {
	if i >= len(text) {
		return -1
	}
	switch text[i] {
	case '"':
		end, _ := skipString(text, i)
		return end
	case '{':
		return skipList(text, i, depth+1, '}')
	case '[':
		return skipList(text, i, depth+1, ']')
	case 't':
		return skipWord(text, i, "true")
	case 'f':
		return skipWord(text, i, "false")
	case 'n':
		return skipWord(text, i, "null")
	}
	return skipNumber(text, i)
}

// skipList returns the index after the object or list that starts at i and ends with
// last, or -1.
func skipList(text []byte, i, depth int, last byte) int {
	if depth > maxDepth {
		return -1
	}
	if i = skipSpace(text, i+1); i < len(text) && text[i] == last {
		return i + 1
	}
	for {
		if last == '}' {
			if i, _ = skipString(text, i); i < 0 {
				return -1
			}
			if i = skipSpace(text, i); i >= len(text) || text[i] != ':' {
				return -1
			}
			i = skipSpace(text, i+1)
		}
		if i = skipValue(text, i, depth); i < 0 {
			return -1
		}
		if i = skipSpace(text, i); i >= len(text) {
			return -1
		}
		if text[i] == last {
			return i + 1
		}
		if text[i] != ',' {
			return -1
		}
		i = skipSpace(text, i+1)
	}
}

func skipWord(text []byte, i int, word string) int {
	if end := i + len(word); end <= len(text) && string(text[i:end]) == word {
		return end
	}
	return -1
}

func skipNumber(text []byte, i int) int {
	if text[i] == '-' {
		i++
	}
	if i < len(text) && text[i] == '0' {
		i++
	} else if i = skipDigits(text, i); i < 0 {
		return -1
	}
	if i < len(text) && text[i] == '.' {
		if i = skipDigits(text, i+1); i < 0 {
			return -1
		}
	}
	if i < len(text) && (text[i] == 'e' || text[i] == 'E') {
		i++
		if i < len(text) && (text[i] == '+' || text[i] == '-') {
			i++
		}
		return skipDigits(text, i)
	}
	return i
}

// skipDigits returns the index after the digits at i, or -1 if there are none.
func skipDigits(text []byte, i int) int {
	start := i
	for i < len(text) && text[i] >= '0' && text[i] <= '9' {
		i++
	}
	if i == start {
		return -1
	}
	return i
}

// members returns the names and values of a valid JSON object. A value is a part of
// object, without room to grow into the rest of it. If a name comes twice, so does the
// member, and the last one counts.
func members(object []byte) iter.Seq2[[]byte, []byte] {
	return func(yield func(name, value []byte) bool) {
		i := skipSpace(object, skipSpace(object, 0)+1)
		for object[i] == '"' {
			end, plain := skipString(object, i)
			raw := object[i+1 : end-1]
			if !plain {
				raw = appendText(nil, raw)
			}
			start := skipSpace(object, skipSpace(object, end)+1)
			end = skipValue(object, start, 0)
			if !yield(raw, object[start:end:end]) {
				return
			}
			i = skipSpace(object, end)
			if object[i] == ',' {
				i = skipSpace(object, i+1)
			}
		}
	}
}
