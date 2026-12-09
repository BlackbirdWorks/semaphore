package flagsource

import (
	"strconv"
	"strings"
	"unicode"
)

// Limits of the text of an object that a message repeats.
const (
	// MaxShown is the length of a text that [Shown] repeats.
	MaxShown = 40
	// MaxLabel is the length of a name that [Label] repeats.
	MaxLabel = 200
)

// clean drops the characters that are not printable.
func clean(text string) string {
	return strings.Map(func(r rune) rune {
		if unicode.IsControl(r) || !unicode.IsPrint(r) {
			return -1
		}

		return r
	}, text)
}

// Shown is a text that a flag set file holds, as a message may repeat it: control characters dropped, cut to
// [MaxShown] characters, quoted. It is the one function that every text derived from an object goes through.
func Shown(text string) string {
	runes := []rune(clean(text))
	if len(runes) > MaxShown {
		return strconv.Quote(string(runes[:MaxShown])) + "..."
	}

	return strconv.Quote(string(runes))
}

// Label is the name of an object (a connection and a key) as a log line or the status shows it: the text itself when
// it is printable and short, and otherwise with the control characters escaped and cut to [MaxLabel] characters.
func Label(text string) string {
	var out strings.Builder

	count := 0

	for _, r := range text {
		if count == MaxLabel {
			_, _ = out.WriteString("...")

			break
		}

		count++

		if unicode.IsControl(r) || !unicode.IsPrint(r) {
			quoted := strconv.QuoteRune(r)
			_, _ = out.WriteString(quoted[1 : len(quoted)-1])

			continue
		}

		_, _ = out.WriteRune(r)
	}

	return out.String()
}
