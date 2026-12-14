package segment_test

import (
	"bytes"
	"errors"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
)

// maxLine is the longest line (line end included) that the reader takes: a longer one is refused whatever it holds,
// even a line that is blank but for one short member (a documented difference of the reference below).
const (
	maxLine   = 4096 + 2
	maxMember = 4096
)

// FuzzReadMemberSet holds the reader of a member file to the plain reference: split the text at line feeds, drop a
// byte order mark at the start, trim the blanks, drop the empty lines, deduplicate. For a file with no long line the
// reader gives exactly the members of the reference (so never more members than lines); a long line is an error.
func FuzzReadMemberSet(f *testing.F) {
	for _, seed := range []string{
		"", "a\nb\n", "a\r\nb\r\n", "\xef\xbb\xbfa\nb", "  a  \n\t\n\n b", "a\nA\na\n", "a\x00b\nc",
		"\xff\xfe\nok", "a\rb\n", "\n\n\n", "\xef\xbb\xbf\xef\xbb\xbfa", " a \n", "a b\n",
		strings.Repeat("x", 4096) + "\n", strings.Repeat("x", 4097) + "\n", strings.Repeat(" ", 5000) + "a\n",
	} {
		f.Add([]byte(seed), uint8(0))
	}

	f.Fuzz(func(t *testing.T, data []byte, limit uint8) {
		if len(data) > 1<<16 {
			t.Skip()
		}

		got, err := segment.ReadMemberSet(bytes.NewReader(data), segment.Limits{})

		want, long := referenceMembers(data)

		if long {
			require.Error(t, err)
			assert.ErrorIs(t, err, segment.ErrMemberTooLong)

			return
		}

		require.NoError(t, err)
		require.Equal(t, len(want), got.Len())

		for member := range want {
			assert.True(t, got.Contains(member), "member %q is lost", member)
		}

		// a row limit that the file exceeds is an error, one that it meets is not
		rows := max(int(limit)%8, 1)
		_, limited := segment.ReadMemberSet(bytes.NewReader(data), segment.Limits{MaxMembers: rows})

		assert.Equal(t, countRows(data) > rows, errors.Is(limited, segment.ErrTooManyMembers))
	})
}

// referenceMembers is the plain reference: the members of data, and whether a line or a member is too long.
func referenceMembers(data []byte) (map[string]struct{}, bool) {
	want := map[string]struct{}{}
	long := false

	for i, line := range bytes.Split(data, []byte("\n")) {
		if len(line) > maxLine-1 {
			long = true
		}

		if i == 0 {
			line = bytes.TrimPrefix(line, []byte("\xef\xbb\xbf"))
		}

		if member := strings.TrimSpace(string(line)); member != "" {
			long = long || len(member) > maxMember
			want[member] = struct{}{}
		}
	}

	return want, long
}

// countRows is the number of lines of data that hold a member (duplicates count).
func countRows(data []byte) int {
	count := 0

	for line := range strings.Lines(string(bytes.TrimPrefix(data, []byte("\xef\xbb\xbf")))) {
		if strings.TrimSpace(line) != "" {
			count++
		}
	}

	return count
}
