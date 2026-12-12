package segment_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/cli/helper"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin/admintest"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
)

// TestRun_noPermission: a server whose ACL refuses a command of the metadata script ends the write with the class of
// the refusal, the text of the server (which names the command), the transport exit code, and one try.
func TestRun_noPermission(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		args []string
	}{
		{name: cmdAdd, args: cmdArgs(cmdAdd, segSnap, "a", "b")},
		{name: cmdBump, args: cmdArgs(cmdBump, segSnap)},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := admintest.StartStub(t, false)
			srv.DenyScript("-- meta", "hset")

			got := runOn(t, valkeyConnector(t, srv.Addr()), "", tt.args...)

			require.ErrorIs(t, got.err, segments.ErrNoPermission)
			require.ErrorIs(t, got.err, segments.ErrStore)
			require.ErrorContains(t, got.err, "NOPERM this user has no permissions to run the 'hset' command")
			assert.Equal(t, helper.ExitTransport, helper.ExitCodeOf(got.err))
			assert.Equal(t, 1, srv.Denied())
		})
	}
}
