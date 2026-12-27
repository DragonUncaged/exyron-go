// Package fault makes the errors that the root package has a kind for, such as an ErrInvalidJob
// that says what is wrong with the job.
//
// The root package imports it, so it cannot import the root package.
package fault

import "fmt"

// New returns an error of a kind. Its text is the one of kind, a colon, and what [fmt.Errorf]
// makes of the rest. It matches kind, and also what the format wraps with %w.
//
// Pass format and args on as they are, here and in a function that calls New. Then go vet checks
// the formats of all callers.
func New(kind error, format string, args ...any) error {
	return fmt.Errorf("%w: %w", kind, fmt.Errorf(format, args...))
}
