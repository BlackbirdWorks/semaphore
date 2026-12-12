package segment_test

import (
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin/admintest"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/segmentstest"
)

const (
	flagLockTTL = "--lock-ttl"
	tinyTTL     = "500ms"
)

// TestRun_lockTTL: add, remove, import and sync take the life of the writer lock from --lock-ttl (one minute when it
// is not given) and pass it to whichever lock the command takes: the lock of the writer (add, remove, import and sync
// with --diff) and, for a swap (import and sync without --diff), the lock of the swap and the lock of the writer
// that marks and records it. A value of under a second is refused by the
// writer with its own error, and nothing is locked or written.
func TestRun_lockTTL(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr      error
		name         string
		args         []string
		wantMembers  []string
		wantWriter   time.Duration
		wantSwapLock time.Duration
	}{
		{
			name: "add: default", args: []string{cmdAdd, "x"},
			wantWriter: segments.DefaultLockTTL, wantMembers: []string{"a", "x"},
		},
		{
			name: "add: set", args: []string{cmdAdd, "x", flagLockTTL, "20s"},
			wantWriter: 20 * time.Second, wantMembers: []string{"a", "x"},
		},
		{
			name: "add: invalid", args: []string{cmdAdd, "x", flagLockTTL, tinyTTL},
			wantErr: segments.ErrBadOptions, wantMembers: []string{"a"},
		},
		{
			name: "remove: default", args: []string{cmdRemove, "a"},
			wantWriter: segments.DefaultLockTTL, wantMembers: []string{},
		},
		{
			name: "remove: set", args: []string{cmdRemove, "a", flagLockTTL, "20s"},
			wantWriter: 20 * time.Second, wantMembers: []string{},
		},
		{
			name: "remove: invalid", args: []string{cmdRemove, "a", flagLockTTL, tinyTTL},
			wantErr: segments.ErrBadOptions, wantMembers: []string{"a"},
		},
		{
			name: "import diff: default", args: []string{cmdImport, flagFrom, urlIDs, flagDiff},
			wantWriter: segments.DefaultLockTTL, wantMembers: []string{"p", "q"},
		},
		{
			name: "import diff: set", args: []string{cmdImport, flagFrom, urlIDs, flagDiff, flagLockTTL, "30s"},
			wantWriter: 30 * time.Second, wantMembers: []string{"p", "q"},
		},
		{
			name: "import diff: invalid", args: []string{cmdImport, flagFrom, urlIDs, flagDiff, flagLockTTL, tinyTTL},
			wantErr: segments.ErrBadOptions, wantMembers: []string{"a"},
		},
		{
			name: "import swap: default", args: []string{cmdImport, flagFrom, urlIDs},
			wantSwapLock: segments.DefaultLockTTL, wantWriter: segments.DefaultLockTTL, wantMembers: []string{"p", "q"},
		},
		{
			name: "import swap: set", args: []string{cmdImport, flagFrom, urlIDs, flagLockTTL, "30s"},
			wantSwapLock: 30 * time.Second, wantWriter: 30 * time.Second, wantMembers: []string{"p", "q"},
		},
		{
			name: "import swap: invalid", args: []string{cmdImport, flagFrom, urlIDs, flagLockTTL, tinyTTL},
			wantErr: segments.ErrBadOptions, wantMembers: []string{"a"},
		},
		{
			name:    "import swap dry run: invalid",
			args:    []string{cmdImport, flagFrom, urlIDs, flagDry, flagLockTTL, tinyTTL},
			wantErr: segments.ErrBadOptions, wantMembers: []string{"a"},
		},
		{
			name: "sync diff: default", args: []string{cmdSync, flagFrom, urlIDs, flagOnce, flagDiff},
			wantWriter: segments.DefaultLockTTL, wantMembers: []string{"p", "q"},
		},
		{
			name: "sync diff: set", args: []string{cmdSync, flagFrom, urlIDs, flagOnce, flagDiff, flagLockTTL, "45s"},
			wantWriter: 45 * time.Second, wantMembers: []string{"p", "q"},
		},
		{
			name: "sync swap: default", args: []string{cmdSync, flagFrom, urlIDs, flagOnce},
			wantSwapLock: segments.DefaultLockTTL, wantWriter: segments.DefaultLockTTL, wantMembers: []string{"p", "q"},
		},
		{
			name: "sync swap: set", args: []string{cmdSync, flagFrom, urlIDs, flagOnce, flagLockTTL, "45s"},
			wantSwapLock: 45 * time.Second, wantWriter: 45 * time.Second, wantMembers: []string{"p", "q"},
		},
		{
			name: "sync: invalid", args: []string{cmdSync, flagFrom, urlIDs, flagOnce, flagLockTTL, tinyTTL},
			wantErr: segments.ErrBadOptions, wantMembers: []string{"a"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			admin := admintest.New()
			mem := segmentstest.NewMemory()
			client := newFakeS3()
			client.put(keyList, "p\nq\n")

			ref := refOfSegment(segVIP)
			_, err := admin.Seed(t.Context(), ref.Key, []string{"a"}, 0)
			require.NoError(t, err)
			mem.Seed(ref, "a")

			var swapLock time.Duration

			admin.AfterCall("LOCK", func() { swapLock = admin.TTLOf(importLockKey) })

			flags := []string{flagConfig, fileS3, flagSegments, segmentsFile, flagSegment, segVIP}
			got := runShared(t, admin, mem, client, slices.Concat(tt.args, flags)...)

			if tt.wantErr != nil {
				require.ErrorIs(t, got.err, tt.wantErr)
			} else {
				require.NoError(t, got.err)
			}

			assert.Equal(t, tt.wantWriter, mem.LockTTL(ref), "the lock of the writer")
			assert.Equal(t, tt.wantSwapLock, swapLock, "the lock of the swap")

			// a swap works in the store of the commands, an edit in the writer's
			members := mem.Members(ref)
			if tt.wantSwapLock != 0 {
				members = admin.Members(ref.Key)
			}

			assert.ElementsMatch(t, tt.wantMembers, slices.Concat(members, []string{}))
		})
	}
}
