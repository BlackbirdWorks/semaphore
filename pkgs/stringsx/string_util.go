package stringsx

import (
	"strings"
	"unicode"
)

// StringToArray is a helper function to convert a slice of strings.
func StringToArray(item []string) []string {
	if len(item) > 0 {
		return strings.Split(item[0], ",")
	}

	return item
}

// TruncateRunes returns text when it has at most limit characters, and otherwise its first limit-1 characters and an
// ellipsis, so that the result has limit characters (none for a limit of zero or less). The cut is on characters,
// never inside one.
func TruncateRunes(text string, limit int) string {
	if limit <= 0 {
		return ""
	}

	runes := []rune(text)
	if len(runes) <= limit {
		return text
	}

	return string(runes[:limit-1]) + "…"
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
