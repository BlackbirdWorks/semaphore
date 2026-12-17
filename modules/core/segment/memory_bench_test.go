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
	var file strings.Builder

	for i := range 20000 {
		file.WriteString("member-" + strconv.Itoa(i) + "\r\n")

		if i%4 == 0 {
			file.WriteString("   \r\n  padded-" + strconv.Itoa(i) + "  \n")
		}
	}

	text := file.String()

	b.ReportAllocs()

	for b.Loop() {
		_, err := segment.ReadMemberSet(strings.NewReader(text), segment.Limits{})
		require.NoError(b, err)
	}
}
