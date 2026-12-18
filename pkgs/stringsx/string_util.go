package stringsx

import (
	"strings"
	"unicode"
	"unicode/utf8"
)

// StringToArray is a helper function to convert a slice of strings.
func StringToArray(item []string) []string {
	if len(item) > 0 {
		return strings.Split(item[0], ",")
	}

	return item
}

// TruncateRunes returns text when it has at most limit characters, and otherwise its first limit-1 characters and an
// ellipsis, so that the result has limit characters (none for a limit of zero or less). The cut is on characters
// (runes), never inside one, and a combining sequence is cut like any other text. A byte that is not valid UTF-8 counts
// as one character: text that fits is returned as it is, and text that is cut shows each such byte as U+FFFD.
func TruncateRunes(text string, limit int) string {
	if limit <= 0 {
		return ""
	}

	// a text of at most limit bytes has at most limit characters
	if len(text) <= limit {
		return text
	}

	count, cut := 0, 0
	clean := true

	for i, r := range text {
		if count == limit-1 {
			cut = i
		}

		count++

		if count > limit {
			if clean {
				return text[:cut] + "…"
			}

			// an invalid byte is shown as U+FFFD, as the conversion to characters makes it
			return string([]rune(text[:cut])) + "…"
		}

		if r == utf8.RuneError {
			clean = false
		}
	}

	return text
}

// SingleLine makes text fit for a message: control characters become spaces, runs of white space become one space, and
// the ends are trimmed, so the result is one line.
func SingleLine(text string) string {
	return strings.Join(strings.Fields(strings.Map(func(r rune) rune {
		if unicode.IsControl(r) {
			return ' '
		}

		return r
	}, text)), " ")
}
