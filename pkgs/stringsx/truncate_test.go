package stringsx_test

import (
	"math/rand/v2"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/pkgs/stringsx"
)

func TestTruncateRunes(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		text  string
		want  string
		limit int
	}{
		{name: "shorter than the limit", text: "abc", limit: 5, want: "abc"},
		{name: "exactly the limit", text: "abcde", limit: 5, want: "abcde"},
		{name: "one over the limit", text: "abcdef", limit: 5, want: "abcd…"},
		{name: "empty text", text: "", limit: 3, want: ""},
		{name: "cuts on characters, not bytes", text: "ééééé", limit: 3, want: "éé…"},
		{name: "a text of characters that fit", text: "\u65e5\u672c\u8a9e", limit: 3, want: "\u65e5\u672c\u8a9e"},
		{name: "a limit of one leaves the ellipsis", text: "ab", limit: 1, want: "…"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, stringsx.TruncateRunes(tt.text, tt.limit))
		})
	}
}

func TestSingleLine(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		text string
		want string
	}{
		{name: "plain text", text: "my-flag", want: "my-flag"},
		{name: "newline and tab", text: "a\nb\tc", want: "a b c"},
		{name: "control characters", text: "a\x07b\x1bc", want: "a b c"},
		{name: "runs of spaces and the ends", text: "  a   b  ", want: "a b"},
		{name: "empty text", text: "", want: ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, stringsx.SingleLine(tt.text))
		})
	}
}

// truncateReference is the former implementation of TruncateRunes, through a slice of runes.
func truncateReference(text string, limit int) string {
	if limit <= 0 {
		return ""
	}

	runes := []rune(text)
	if len(runes) <= limit {
		return text
	}

	return string(runes[:limit-1]) + "…"
}

// TestTruncateRunes_SameAsRunes compares TruncateRunes with the implementation through a slice of runes over seeded
// random texts of ASCII, multi-byte characters, combining marks and invalid UTF-8, for limits around every length.
func TestTruncateRunes_SameAsRunes(t *testing.T) {
	t.Parallel()

	pieces := []string{
		"a", "b", " ", "\u00e9", "\u65e5", "\U0001F600", "\u0301", "e\u0301", "\xff", "\xc3", "\xe6\x97", "\u2026",
		"\x00",
	}
	rnd := rand.New(rand.NewPCG(7, 11))

	texts := append(make([]string, 0, 303), "", "\xff", "e\u0301")

	for range 300 {
		parts := make([]string, rnd.IntN(12))
		for i := range parts {
			parts[i] = pieces[rnd.IntN(len(pieces))]
		}

		texts = append(texts, strings.Join(parts, ""))
	}

	for i, text := range texts {
		t.Run(strconv.Itoa(i), func(t *testing.T) {
			t.Parallel()

			for limit := -2; limit <= len(text)+2; limit++ {
				assert.Equal(t, truncateReference(text, limit), stringsx.TruncateRunes(text, limit),
					"text %q limit %d", text, limit)
			}
		})
	}
}

func BenchmarkTruncateRunes(b *testing.B) {
	long := strings.Repeat("flag-key-\u00e9\u65e5", 40)

	for _, testCase := range []struct {
		name  string
		text  string
		limit int
	}{
		{"fits ascii", "my-flag-key", 64},
		{"fits multibyte", "ééééééééé", 64},
		{"cut", long, 64},
	} {
		b.Run(testCase.name, func(b *testing.B) {
			b.ReportAllocs()

			for b.Loop() {
				_ = stringsx.TruncateRunes(testCase.text, testCase.limit)
			}
		})
	}
}
