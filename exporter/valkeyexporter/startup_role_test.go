package valkeyexporter_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/valkeyexporter"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

// TestExporter_Export_StartupRole: the role of the server is read when the exporter connects. A replica is
// suspected; the first write decides (the warning comes only with a refused write); a server that refuses ROLE is
// not an error.
func TestExporter_Export_StartupRole(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		role         string
		denyRole     bool
		refuseWrites bool
		wantErr      bool
		wantReadOnly bool
		wantWarnings int
		wantLeft     int
		wantCount    int64
	}{
		{name: "a primary", role: "master", wantCount: 5},
		{
			name: "a replica that refuses the write", role: "slave", refuseWrites: true, wantErr: true,
			wantReadOnly: true, wantWarnings: 1,
		},
		{
			name: "a replica that accepts the write: no warning, no end of a state", role: "slave", wantCount: 5,
		},
		{name: "ROLE refused by an ACL", role: "master", denyRole: true, wantCount: 5},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store, fake := fakeEnv(t)
			fake.SetRole(tt.role)

			if tt.denyRole {
				fake.Deny("NOPERM this user has no permissions to run the 'role' command", "ROLE")
			}

			if tt.refuseWrites {
				fake.InjectQueueReply("READONLY You can't write against a read only replica.", 0)
			}

			logger, logs := slogutil.NewObserver(-8)
			ctx := logctx.With(t.Context(), logger)
			exp := hourOnly(store)

			//nolint:errcheck // best-effort cleanup in test teardown
			t.Cleanup(func() { _ = exp.Close() })

			used := now().Add(-time.Minute)
			err := exp.Export(ctx, []exporter.ExportableEvent{usage("s", "a", 5, used)})

			if tt.wantErr {
				require.ErrorIs(t, err, valkeyexporter.ErrBatch)
			} else {
				require.NoError(t, err)
			}

			hash, _ := fake.Hash(hourKey("p", "s", hourOf(used)))

			assert.Equal(t, tt.wantReadOnly, exp.ReadOnly())
			assert.Equal(t, tt.wantWarnings, logs.FilterMessageSnippet("read-only endpoint").Len())
			assert.Equal(t, tt.wantLeft, logs.FilterMessageSnippet("accepts writes again").Len())
			assert.Equal(t, tt.wantCount, hash["a"])
		})
	}
}
