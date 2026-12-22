package redisexporter_test

import (
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/redisexporter"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
	"github.com/blackbirdworks/semaphore/testhelpers/valkeyfake"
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
	}{
		{name: "a primary", role: "master"},
		{
			name:         "a replica that refuses the write",
			role:         "slave",
			refuseWrites: true,
			wantErr:      true,
			wantReadOnly: true,
			wantWarnings: 1,
		},
		{name: "a replica that accepts the write: no warning", role: "slave"},
		{name: "ROLE refused by an ACL", role: "master", denyRole: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fake := valkeyfake.Start(t, now)
			fake.SetRole(tt.role)

			if tt.denyRole {
				fake.Deny("NOPERM this user has no permissions to run the 'role' command", "ROLE")
			}

			if tt.refuseWrites {
				fake.InjectQueueReply("READONLY You can't write against a read only replica.", 0)
			}

			logger, logs := slogutil.NewObserver(-8)
			ctx := logctx.With(t.Context(), logger)
			exp := &redisexporter.Exporter{Dial: dialTo(fake), KeyPrefix: "p", HourlyRetention: time.Hour, Now: now}

			//nolint:errcheck // best-effort cleanup in test teardown
			t.Cleanup(func() { _ = exp.Close() })

			err := exp.Export(ctx, []exporter.ExportableEvent{usage("s", "a", 5, now().Add(-time.Minute))})

			if tt.wantErr {
				require.ErrorIs(t, err, redisexporter.ErrBatch)
			} else {
				require.NoError(t, err)
			}

			assert.Equal(t, tt.wantReadOnly, exp.ReadOnly())
			assert.Equal(t, tt.wantWarnings, logs.FilterMessageSnippet("read-only endpoint").Len())
		})
	}
}

// TestExporter_RoundTrips: go-redis sends the transactions one after the other, so a trip is counted for each of them:
// the role, the probe and one for each chunk of 500 flags.
func TestExporter_RoundTrips(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		flags int
		want  int64
	}{
		{name: "one chunk", flags: 100, want: 3},
		{name: "twenty chunks", flags: 10_000, want: 22},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fake := valkeyfake.Start(t, now)
			exp := &redisexporter.Exporter{Dial: dialTo(fake), KeyPrefix: "p", HourlyRetention: time.Hour, Now: now}

			//nolint:errcheck // best-effort cleanup in test teardown
			t.Cleanup(func() { _ = exp.Close() })

			used := now().Add(-time.Minute)
			records := make([]exporter.ExportableEvent, 0, tt.flags)

			for i := range tt.flags {
				records = append(records, usage("s", "flag-"+strconv.Itoa(i), 1, used))
			}

			require.NoError(t, exp.Export(t.Context(), records))
			assert.Equal(t, tt.want, exp.RoundTrips())
		})
	}
}
