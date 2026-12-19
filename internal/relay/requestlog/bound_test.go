package requestlog_test

import (
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/internal/relay/requestlog"
)

func TestBound(t *testing.T) {
	t.Parallel()

	limit := requestlog.MaxFieldBytes
	// "é" is two bytes: a cut in the middle of one must back up to its start
	split := strings.Repeat("a", limit-1) + "é" + "tail"

	tests := []struct {
		name       string
		value      string
		want       string
		wantPrefix string
	}{
		{name: "empty", value: "", want: ""},
		{name: "at the limit", value: strings.Repeat("a", limit), want: strings.Repeat("a", limit)},
		{
			name: "one over", value: strings.Repeat("a", limit+1),
			wantPrefix: strings.Repeat("a", limit) + "...[cut: 2049 bytes]",
		},
		{name: "inside a character", value: split, wantPrefix: strings.Repeat("a", limit-1) + "...[cut: 2053 bytes]"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got := requestlog.Bound(tt.value)
			if tt.wantPrefix == "" {
				assert.Equal(t, tt.want, got)

				return
			}

			assert.Equal(t, tt.wantPrefix, got)
			assert.True(t, utf8.ValidString(got))
		})
	}
}
