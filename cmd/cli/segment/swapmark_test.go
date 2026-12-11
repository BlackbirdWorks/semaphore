package segment_test

import (
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/cli/helper"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin/admintest"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/segmentstest"
)

const (
	importLockKey = liveKey + ":import:lock"
	opLock        = "LOCK"
	opSetPending  = "SETPENDING"
	opClearMark   = "CLEARPENDING"
	keySet        = "SET " + snapVers
)

const unmarkWant = "segment: the input holds no valid id: an empty import would wipe the segment " +
	"(use --allow-empty)\n" +
	"state: a pending mark is left on the segment, because clearing it failed: the next call announces it\n" +
	"next: run: semaphore-cli segment bump --config s3.yaml --segments segments.yaml --segment vip " +
	"(it announces the mark; the same command again is refused as before)"

func swapArgs() []string {
	return append([]string{cmdImport, flagFrom, urlIDs}, s3Common(fileS3)...)
}

// TestRun_swapImportMarksUnderItsLock: the swap import sets its pending mark while it holds the lock of the segment,
// under the token of that lock. A bump of another process that comes in once the lock is taken is refused (the store
// decides: one lock for the writer and the import), so it cannot end the record of the swap.
func TestRun_swapImportMarksUnderItsLock(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		wantVersion string
		wantPending string
		interleave  bool
	}{
		{name: "no other process", wantVersion: "1", wantPending: ""},
		{name: "a bump comes in while the lock is held", interleave: true, wantVersion: "1", wantPending: ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			admin, mem, client := admintest.New(), segmentstest.NewMemory(), newFakeS3()
			client.put(keyList, "a\nb\n")

			if tt.interleave {
				done := false

				admin.AfterCall(opLock, func() {
					if done {
						return
					}

					done = true

					bump := runShared(t, admin, mem, client, append([]string{cmdBump}, s3Common(fileS3)...)...)
					assert.ErrorIs(t, bump.err, segments.ErrWriterRunning)
				})
			}

			got := runShared(t, admin, mem, client, swapArgs()...)
			require.NoError(t, got.err)

			meta := mem.Hash(vipMeta)
			assert.Equal(t, tt.wantVersion, meta["version"])
			assert.Equal(t, tt.wantPending, meta["pending"])
		})
	}
}

// TestRun_swapImportMarkIsSetWhileLocked: when the mark is written the import lock is already held.
func TestRun_swapImportMarkIsSetWhileLocked(t *testing.T) {
	t.Parallel()

	admin, mem, client := admintest.New(), segmentstest.NewMemory(), newFakeS3()
	client.put(keyList, "a\nb\n")

	var held []bool

	mem.AfterCall(opSetPending, func() { held = append(held, slices.Contains(admin.Keys(), importLockKey)) })

	got := runShared(t, admin, mem, client, swapArgs()...)
	require.NoError(t, got.err)
	assert.Equal(t, []bool{true}, held)
}

// TestRun_swapImportUnmarkFails: an import that changed nothing and could not take its mark away says so; its own
// error stays the main one and keeps its exit code.
func TestRun_swapImportUnmarkFails(t *testing.T) {
	t.Parallel()

	admin, mem, client := admintest.New(), segmentstest.NewMemory(), newFakeS3()
	client.put(keyList, "")
	mem.Fail(opClearMark, 1)

	got := runShared(t, admin, mem, client, swapArgs()...)
	require.Error(t, got.err)
	assert.Equal(t, helper.ExitInvalid, helper.ExitCodeOf(got.err))
	assert.Equal(t, unmarkWant, got.err.Error())
	assert.NotEmpty(t, mem.Hash(vipMeta)["pending"])
}

// TestRun_swapImportUnmarkFailsStoreDown: an empty input is refused as before when the same command runs again, so the
// hint names bump even when bump cannot say now whether it has work (the store does not answer): "run the same command
// again" would be refused again.
func TestRun_swapImportUnmarkFailsStoreDown(t *testing.T) {
	t.Parallel()

	admin, mem, client := admintest.New(), segmentstest.NewMemory(), newFakeS3()
	client.put(keyList, "")
	mem.Fail(opClearMark, 1)
	mem.FailFrom("META", 1) // the check of bump reads the record of a lookup segment without a version key

	args := []string{cmdImport, flagFrom, urlIDs, flagConfig, fileS3, flagSegments, segmentsFile, flagSegment, "bare"}
	got := runShared(t, admin, mem, client, args...)
	require.ErrorIs(t, got.err, segmentadmin.ErrEmptyInput)
	assert.Contains(t, got.err.Error(), "next: when the store answers again, run: semaphore-cli segment bump")
	assert.Contains(t, got.err.Error(), "--segment bare")
	assert.NotContains(t, got.err.Error(), "next: run the same command again")
}

// TestRun_swapImportRecordUnreadable: a swap that is done and whose record could not read the metadata says so, with
// the state of the members, and names bump (which records the change); the mark stays for the repair.
func TestRun_swapImportRecordUnreadable(t *testing.T) {
	t.Parallel()

	admin, mem, client := admintest.New(), segmentstest.NewMemory(), newFakeS3()
	client.put(keyList, "a\nb\n")
	mem.Fail("META", 1)

	got := runShared(t, admin, mem, client, swapArgs()...)
	require.ErrorIs(t, got.err, segments.ErrMetaUnreadable)
	assert.Equal(t, helper.ExitTransport, helper.ExitCodeOf(got.err))
	assert.Contains(t, got.err.Error(),
		"state: the members and the version key are written, the metadata record is not: it could not be read")
	assert.Contains(t, got.err.Error(), "next: run: semaphore-cli segment bump")
	assert.NotContains(t, got.err.Error(), "run the same command again", "the swap is done: a repeat would swap again")
	assert.NotContains(t, got.err.Error(), "this call wrote nothing after the failed read")
	assert.NotEmpty(t, mem.Hash(vipMeta)["pending"])
}

// snapSwapArgs is the swap import of the snapshot segment that declares a version key.
func snapSwapArgs() []string {
	return append([]string{cmdImport, flagFrom, urlIDs}, snapS3Common()...)
}

func snapS3Common() []string {
	return []string{flagConfig, fileS3, flagSegments, segmentsFile, flagSegment, segSnap}
}

// TestRun_swapImportRerunSignalsOnce: a swap whose record failed leaves its mark; the same command again replaces that
// mark, and the version key of each run is written once, by the swap itself: the record never writes it again.
func TestRun_swapImportRerunSignalsOnce(t *testing.T) {
	t.Parallel()

	admin, mem, client := admintest.New(), segmentstest.NewMemory(), newFakeS3()
	client.put(keyList, "a\nb\n")
	mem.Fail(opWriteMeta, 1)

	failed := runShared(t, admin, mem, client, snapSwapArgs()...)
	require.ErrorIs(t, failed.err, segments.ErrMetaNotWritten)
	assert.NotEmpty(t, mem.Hash(snapMeta)["pending"], "the failed record leaves its mark")
	assert.Equal(t, 1, countOf(admin.Calls(), "SWAP"))
	assert.Equal(t, 1, countOf(admin.Calls(), keySet), "the first swap writes the key once")
	assert.Equal(t, 0, countOf(mem.Calls(), "ANNOUNCE"), "the record writes no key")

	again := runShared(t, admin, mem, client, snapSwapArgs()...)
	require.NoError(t, again.err)

	assert.Equal(t, 2, countOf(admin.Calls(), "SWAP"))
	assert.Equal(t, 2, countOf(admin.Calls(), keySet), "one key write for each run that swaps")
	assert.Equal(t, 0, countOf(mem.Calls(), "ANNOUNCE"), "the record writes no second key")
	assert.Equal(t, "1", mem.Hash(snapMeta)["version"])
	assert.NotContains(t, mem.Hash(snapMeta), "pending")
}

// TestRun_swapImportWritesKeyOnce: a plain successful swap import of a snapshot segment with a version key writes
// that key once, in the swap, and the record writes none.
func TestRun_swapImportWritesKeyOnce(t *testing.T) {
	t.Parallel()

	admin, mem, client := admintest.New(), segmentstest.NewMemory(), newFakeS3()
	client.put(keyList, "a\nb\n")

	got := runShared(t, admin, mem, client, snapSwapArgs()...)
	require.NoError(t, got.err)

	assert.Equal(t, 1, countOf(admin.Calls(), keySet))
	assert.Equal(t, 0, countOf(mem.Calls(), "ANNOUNCE"))
	assert.Equal(t, "1", mem.Hash(snapMeta)["version"])
}

func countOf(calls []string, prefix string) int {
	total := 0

	for _, call := range calls {
		if strings.HasPrefix(call, prefix) {
			total++
		}
	}

	return total
}
