package segment_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestRun_dynamoSyncStampOfAStaleWriter: the stamp of a source is written outside the port, after the call of the
// writer returned, so a writer that lost the segment in between (another writer took the lock and changed the members)
// still writes its stamp. The stamp carries the metadata version that the writer's own record produced, and a round
// skips only for the version that the metadata has now: the late stamp is for a version that is gone, so the next sync
// reads the source and puts it back.
func TestRun_dynamoSyncStampOfAStaleWriter(t *testing.T) {
	t.Parallel()

	world := newWorld()
	world.s3.put("ids/list.txt", "a\nb\n")

	args := []string{cmdSync, flagOnce, flagFrom, ddbListURL, flagSegment, ddbSnap}
	done := false

	world.mem.AfterCall(
		"UNLOCK",
		func() { // the import has recorded and released its lock; its stamp is not written yet
			if done {
				return
			}

			done = true

			out := world.run(t, nil, "", cmdAdd, "zz", flagSegment, ddbSnap)
			assert.NoError(t, out.err)
		},
	)

	first := world.run(t, nil, "", args...)
	require.NoError(t, first.err)
	require.Contains(t, world.plain.stamps[ddbSnap], "|", "the stale writer wrote its stamp after the take-over")
	assert.ElementsMatch(t, []string{"a", "b", "zz"}, world.mem.Members(refFor(ddbSnap)))

	before := gets(world.s3)
	second := world.run(t, nil, "", args...)
	require.NoError(t, second.err)

	assert.Greater(t, gets(world.s3), before, "the late stamp does not skip the round")
	assert.ElementsMatch(t, []string{"a", "b"}, world.mem.Members(refFor(ddbSnap)), "the source is put back")
}

// TestRun_dynamoSyncForgetCostsARead: a writer that removes the stamp of another source (it forgets before its first
// write, and a stale writer may do so after the other writer stamped) only makes the next sync of that source read
// again: a missing stamp never skips a round.
func TestRun_dynamoSyncForgetCostsARead(t *testing.T) {
	t.Parallel()

	world := newWorld()
	world.s3.put("ids/list.txt", "a\nb\n")

	args := []string{cmdSync, flagOnce, flagFrom, ddbListURL, flagSegment, ddbSnap}

	require.NoError(t, world.run(t, nil, "", args...).err)
	require.Contains(t, world.plain.stamps[ddbSnap], "|")

	out := world.run(t, nil, "c\n", cmdImport, flagFrom, "-", flagSegment, ddbSnap)
	require.NoError(t, out.err)
	assert.NotContains(t, world.plain.stamps, ddbSnap, "the import of other members forgot the stamp")

	before := gets(world.s3)
	require.NoError(t, world.run(t, nil, "", args...).err)

	assert.Greater(t, gets(world.s3), before, "no stamp, no skip")
	assert.ElementsMatch(t, []string{"a", "b"}, world.mem.Members(refFor(ddbSnap)))
}
