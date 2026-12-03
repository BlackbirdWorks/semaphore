package stringsx_test

import (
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
