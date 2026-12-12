package dynamodbstore_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// onlyMember is the one member of the set.
const onlyMember = "only"

// Removing the last member of a set segment leaves a segment with no member, one raised version, and no error on any
// read. It runs on the fake and on the emulator (which refused DELETE of the last element of a set until gopherstack
// 1.10.2, https://github.com/BlackbirdWorks/gopherstack/issues/2576).
func TestWriter_removingTheLastMemberOfASet(t *testing.T) {
	t.Parallel()

	env := newRig(t)
	ctx := instantCtx(t)

	_, err := env.writer.Add(ctx, segSet, []string{onlyMember})
	require.NoError(t, err)

	rep, err := env.writer.Remove(ctx, segSet, []string{onlyMember})
	require.NoError(t, err)
	assert.Equal(t, int64(1), rep.Removed)

	assert.Empty(t, env.members(t, segSet))

	version, pending := env.version(t, segSet)
	assert.Equal(t, [2]any{int64(2), ""}, [2]any{version, pending})

	found, err := env.backend.Contains(ctx, refOf(segSet), []string{onlyMember})
	require.NoError(t, err)
	assert.Equal(t, []bool{false}, found)

	count, more, err := env.backend.Count(ctx, refOf(segSet), 0)
	require.NoError(t, err)
	assert.Equal(t, [2]any{int64(0), false}, [2]any{count, more})
}
