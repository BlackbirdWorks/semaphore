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
		{name: "zero", text: "abc", limit: 0},
		{name: "negative", text: "abc", limit: -1},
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
