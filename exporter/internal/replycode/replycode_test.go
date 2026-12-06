package replycode_test

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/exporter/internal/replycode"
)

func TestOf(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		text string
		want string
	}{
		{"noperm", "NOPERM this user has no permissions on key flags", "NOPERM"},
		{"moved", "MOVED 3999 10.0.0.5:6379", "MOVED"},
		{"wrongpass", "WRONGPASS invalid username-password pair", "WRONGPASS"},
		{"loading", "LOADING Redis is loading the dataset", "LOADING"},
		{"alone", "READONLY", "READONLY"},
		{"digits and underscore", "CODE_2 rest", "CODE_2"},
		{"empty", "", "ERR"},
		{"leading space", " NOPERM", "ERR"},
		{"lowercase", "err lowercase", "ERR"},
		{"tab inside", "TENANT:flags\tsecret rest", "ERR"},
		{"newline inside", "ERR\nkey rest", "ERR"},
		{"colon", "TENANT:flags too many", "ERR"},
		{"digit first", "1ERR rest", "ERR"},
		{"underscore first", "_ERR rest", "ERR"},
		{"non ascii", "ERRÄ rest", "ERR"},
		{"32 bytes", strings.Repeat("A", 32) + " x", strings.Repeat("A", 32)},
		{"33 bytes", strings.Repeat("A", 33) + " x", "ERR"},
		{"200 bytes", strings.Repeat("A", 200), "ERR"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, replycode.Of(tt.text))
		})
	}
}
