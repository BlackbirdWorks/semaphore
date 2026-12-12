package segment_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/cli/helper"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin/admintest"
)

const wantReadOnlyLine = "the store is read-only (a replica): point the segment at the writable endpoint; " +
	"on a global datastore that is the primary region's endpoint"

// TestRun_readOnlyStore: a write against a read-only endpoint ends with one clear line and the transport exit code,
// the typed error stays in the chain, nothing is written, and no note about a temporary key appears (none was made).
func TestRun_readOnlyStore(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		args []string
	}{
		{name: "swap import", args: []string{cmdImport, flagFrom, "-"}},
		{name: "diff import", args: []string{cmdImport, flagFrom, "-", flagDiff}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := admintest.New()
			_, err := store.Seed(t.Context(), liveKey, []string{"x"}, 0)
			require.NoError(t, err)

			store.ReadOnly()

			got := runCmd(t, store, "a\n", files(), append(tt.args, common(segVIP)...)...)

			require.ErrorIs(t, got.err, segmentadmin.ErrReadOnly)
			assert.Equal(t, helper.ExitTransport, helper.ExitCodeOf(got.err))
			require.ErrorContains(t, got.err, wantReadOnlyLine)
			assert.NotContains(t, got.err.Error(), "READONLY", "no server text, one line")
			assert.NotContains(t, got.all(), "temporary key")
			assert.Equal(t, []string{"x"}, store.Members(liveKey))
		})
	}
}
