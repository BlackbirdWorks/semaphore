package stringsx_test

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/pkgs/stringsx"
)

// A limit of zero or less leaves nothing, and never panics.
func TestTruncateRunes_NoRoom(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		text  string
		limit int
	}{
		{name: "zero", text: "xyz", limit: 0},
		{name: "negative", text: "xyz", limit: -1},
		{name: "very negative", text: "ééé", limit: -1 << 31},
		{name: "empty text, zero", text: "", limit: 0},
		{name: "empty text, negative", text: "", limit: -3},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.NotPanics(t, func() { assert.Empty(t, stringsx.TruncateRunes(tt.text, tt.limit)) })
		})
	}
}

// A byte that is not valid UTF-8 is one character: text that fits is returned as it is, text that is cut is cut on
// characters, and a combining sequence is cut by rune.
func TestTruncateRunes_InvalidAndCombining(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		text  string
		want  string
		limit int
	}{
		{name: "invalid byte that fits is kept", text: "a\xffb", limit: 3, want: "a\xffb"},
		{name: "invalid bytes count one each", text: "a\xff\xfeb", limit: 3, want: "a\ufffd\u2026"},
		{name: "invalid byte cut away", text: "ab\xffcd", limit: 3, want: "ab\u2026"},
		{name: "combining mark counts as a character", text: "e\u0301e\u0301", limit: 3, want: "e\u0301\u2026"},
		{name: "cut between a letter and its mark", text: "abe\u0301", limit: 3, want: "ab\u2026"},
		{name: "text that fits", text: "héllo", limit: 5, want: "héllo"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, stringsx.TruncateRunes(tt.text, tt.limit))
		})
	}
}
