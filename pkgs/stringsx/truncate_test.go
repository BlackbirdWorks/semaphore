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
		limit int
		want  string
	}{
		{name: "shorter than the limit", text: "abc", limit: 5, want: "abc"},
		{name: "exactly the limit", text: "abcde", limit: 5, want: "abcde"},
		{name: "one over the limit", text: "abcdef", limit: 5, want: "abcd…"},
		{name: "empty text", text: "", limit: 3, want: ""},
		{name: "cuts on characters, not bytes", text: "ééééé", limit: 3, want: "éé…"},
		{name: "a text of characters that fit", text: "日本語", limit: 3, want: "日本語"},
		{name: "a limit of one leaves the ellipsis", text: "ab", limit: 1, want: "…"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, stringsx.TruncateRunes(tt.text, tt.limit))
		})
	}
}
