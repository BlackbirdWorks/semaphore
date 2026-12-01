package stringsx

import "strings"

// StringToArray is a helper function to convert a slice of strings.
func StringToArray(item []string) []string {
	if len(item) > 0 {
		return strings.Split(item[0], ",")
	}

	return item
}

// TruncateRunes returns text when it has at most limit characters, and otherwise its first limit-1 characters and an
// ellipsis, so that the result has limit characters. The cut is on characters, never inside one.
func TruncateRunes(text string, limit int) string {
	runes := []rune(text)
	if len(runes) <= limit {
		return text
	}

	return string(runes[:limit-1]) + "…"
}
