package controlplane_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/controlplane"
)

// dateOfTree decodes the tree into values that have no type of their own, and returns the date of the first scheduled
// step of the flag d: a decode tells a timestamp from a string.
func dateOfTree(t *testing.T, tree *controlplane.FlagsTree) any {
	t.Helper()

	var out map[string]map[string]any

	require.NoError(t, tree.Decode(&out))

	steps, ok := out["d"]["scheduledRollout"].([]any)
	require.True(t, ok)
	require.Len(t, steps, 1)

	step, ok := steps[0].(map[string]any)
	require.True(t, ok)

	return step["date"]
}

// The strict read of an entry gives a quoted date the tag of a timestamp, and Restore gives it back as the text had
// it.
func TestFlagsTree_Restore(t *testing.T) {
	t.Parallel()

	const (
		quoted = "d:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n" +
			"  scheduledRollout:\n    - date: \"2030-01-01T12:00:00Z\"\n      variations: {a: 2}\n"
		plain = "d:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n" +
			"  scheduledRollout:\n    - date: 2030-01-01T12:00:00Z\n      variations: {a: 2}\n"
	)

	instant := time.Date(2030, 1, 1, 12, 0, 0, 0, time.UTC)

	tests := []struct {
		wantRead     any
		wantRewrite  any
		wantRestored any
		name         string
		data         string
	}{
		{
			name: "a quoted date is a string, a time after the strict read, a string again after Restore",
			data: quoted, wantRead: "2030-01-01T12:00:00Z", wantRewrite: instant, wantRestored: "2030-01-01T12:00:00Z",
		},
		{
			name: "an unquoted date is a time in the text and stays one",
			data: plain, wantRead: instant, wantRewrite: instant, wantRestored: instant,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			tree, err := controlplane.ParseFlagsTree([]byte(tt.data))
			require.NoError(t, err)

			entries, isPlain := tree.Entries()
			require.True(t, isPlain)

			assert.Equal(t, tt.wantRead, dateOfTree(t, tree), "as the text gave it")

			_, _, err = tree.ReadEntries(entries)
			require.NoError(t, err)
			assert.Equal(t, tt.wantRewrite, dateOfTree(t, tree), "after the strict read")

			tree.Restore()
			assert.Equal(t, tt.wantRestored, dateOfTree(t, tree), "after Restore")

			// the restored tree is read again as it was the first time
			_, _, err = tree.ReadEntries(entries)
			require.NoError(t, err)
			assert.Equal(t, tt.wantRewrite, dateOfTree(t, tree), "after the second strict read")
		})
	}
}

// The list of the entries is made once, before the checks: a second call gives the same digests.
func TestFlagsTree_Entries_Memo(t *testing.T) {
	t.Parallel()

	tree, err := controlplane.ParseFlagsTree([]byte("d:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n"))
	require.NoError(t, err)

	first, isPlain := tree.Entries()
	require.True(t, isPlain)

	_, _, err = tree.ReadEntries(first)
	require.NoError(t, err)

	second, isPlain := tree.Entries()
	require.True(t, isPlain)
	assert.Equal(t, first, second)
}
