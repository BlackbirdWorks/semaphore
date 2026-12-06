// Package replycode reduces the text of an error reply of a Redis-compatible server to its code word. The usage
// exporters and the usage adapters share it, so that no reply text (which can name a key or an address) reaches an
// error or a log. It imports only the standard library, as the public usage family must. It is exported only so that
// the exporters of the relay and the usage adapters can both import it (Go's internal rule does not reach from the
// exporters into this tree): it carries no compatibility promise for outside callers and may change without notice.
package replycode

import "strings"

const (
	// Fallback is the code of a reply whose first word is not a code.
	Fallback = "ERR"

	maxLen = 32
)

// Of returns the code of a reply text: the text up to the first space, when it is 1 to 32 bytes of [A-Z][A-Z0-9_]*.
// Anything else (empty, lowercase, a tab or a newline inside, non-ASCII, longer) is [Fallback].
func Of(text string) string {
	code, _, _ := strings.Cut(text, " ")

	if !valid(code) {
		return Fallback
	}

	return code
}

// valid is the check [A-Z][A-Z0-9_]{0,31} over the bytes of code.
func valid(code string) bool {
	if code == "" || len(code) > maxLen {
		return false
	}

	for i := range len(code) {
		c := code[i]

		switch {
		case c >= 'A' && c <= 'Z':
		case i > 0 && (c >= '0' && c <= '9' || c == '_'):
		default:
			return false
		}
	}

	return true
}
