package segment_test

import (
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
)

// BenchmarkReadMemberSet reads a file of 20000 members, with a blank line and a padded line after every fourth. It
// reports; it asserts nothing.
func BenchmarkReadMemberSet(b *testing.B) {
	lines := make([]string, 0, 30000)

	for i := range 20000 {
		lines = append(lines, "member-"+strconv.Itoa(i)+"\r")

		if i%4 == 0 {
			lines = append(lines, "   \r", "  padded-"+strconv.Itoa(i)+"  ")
		}
	}

	text := strings.Join(lines, "\n")

	b.ReportAllocs()

	for b.Loop() {
		_, err := segment.ReadMemberSet(strings.NewReader(text), segment.Limits{})
		require.NoError(b, err)
	}
}
