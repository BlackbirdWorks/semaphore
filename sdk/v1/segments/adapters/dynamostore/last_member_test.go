//go:build !docker

package dynamostore_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Removing the last member of a set segment leaves a segment with no member, one raised version, and no error on any
// read. It runs on the fake only: the emulator refuses DELETE of the last element of a set
// (https://github.com/BlackbirdWorks/gopherstack/issues/2576); enable it in the docker build when that is fixed.
func TestWriter_removingTheLastMemberOfASet(t *testing.T) {
	t.Parallel()

	env := newRig(t)
	ctx := t.Context()

	_, err := env.writer.Add(ctx, segSet, []string{"only"})
	require.NoError(t, err)

	rep, err := env.writer.Remove(ctx, segSet, []string{"only"})
	require.NoError(t, err)
	assert.Equal(t, int64(1), rep.Removed)

	assert.Empty(t, env.members(t, segSet))

	version, pending := env.version(t, segSet)
	assert.Equal(t, [2]any{int64(2), ""}, [2]any{version, pending})

	found, err := env.backend.Contains(ctx, refOf(segSet), []string{"only"})
	require.NoError(t, err)
	assert.Equal(t, []bool{false}, found)

	count, more, err := env.backend.Count(ctx, refOf(segSet), 0)
	require.NoError(t, err)
	assert.Equal(t, [2]any{int64(0), false}, [2]any{count, more})
}
