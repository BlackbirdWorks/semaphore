package dynamodbrollup_test

import (
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/usagekit/dynamoschema"
)

// TestDocs_numbers: every number that a comment of rollup.go (or of the types it moved to package store) states is the
// value of the constant behind it.
func TestDocs_numbers(t *testing.T) {
	t.Parallel()

	var raw []byte

	for _, path := range []string{"rollup.go", "../../store/rollup.go"} {
		file, err := os.ReadFile(path)
		require.NoError(t, err)

		raw = append(raw, file...)
	}

	src := strings.Join(strings.Fields(strings.ReplaceAll(string(raw), "//", " ")), " ")

	tests := []struct {
		name string
		want string
	}{
		{
			name: "the pass numbers",
			want: fmt.Sprintf("(%d first, %d second, %d final, %d confirm)",
				dynamoschema.PassFirst, dynamoschema.PassSecond, dynamoschema.PassFinal, dynamoschema.PassConfirm),
		},
		{
			name: "the confirm delay",
			want: "longer than " + durationWord(dynamoschema.ConfirmDelay) + " (the confirm delay)",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Contains(t, src, tt.want)
		})
	}
}

// durationWord is the word that the comments use for a delay of a whole hour.
func durationWord(d time.Duration) string {
	if d == time.Hour {
		return "an hour"
	}

	return d.String()
}
