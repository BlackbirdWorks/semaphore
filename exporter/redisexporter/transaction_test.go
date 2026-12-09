package redisexporter_test

import (
	"context"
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

func hourKey(prefix, set string, at time.Time) string {
	return prefix + ":v1:{" + set + "}:h:" + at.Truncate(time.Hour).Format("2006-01-02T15")
}

// TestExporter_Export_PartialFailureIsolation verifies that committed sets are remembered across partial batch
// failures, permanent per-command refusals drop cleanly without blocking other sets or retrying forever,
// lost EXEC answers settle via delivery markers without double-counting, and flush timeouts bound hung stores.
func TestExporter_Export_PartialFailureIsolation(t *testing.T) {
	t.Parallel()

	used := now().Add(-time.Minute)

	tests := []struct {
		setup           func(fake *valkeyfake.Store, exp *redisexporter.Exporter)
		events          func() []exporter.ExportableEvent
		wantErr         error
		name            string
		wantCountsA     int64
		wantCountsB     int64
		wantDropped     int64
		wantRemembered  int
		wantMarkerRefus bool
		retryClean      bool
		useShortTimeout bool
	}{
		{
			name: "runtime WRONGTYPE refusal on one flag drops only that count and never retries",
			events: func() []exporter.ExportableEvent {
				return []exporter.ExportableEvent{usage("s", "a", 5, used), usage("s", "b", 7, used)}
			},
			setup: func(fake *valkeyfake.Store, _ *redisexporter.Exporter) {
				fake.InjectReply("WRONGTYPE Operation against a key holding the wrong kind of value", 1)
			},
			wantCountsA: 5,
			wantDropped: 7,
		},
		{
			name: "permanent queue NOPERM drops only that set across flushes",
			events: func() []exporter.ExportableEvent {
				return []exporter.ExportableEvent{usage("s", "a", 5, used), usage("s2", "b", 7, used)}
			},
			setup: func(fake *valkeyfake.Store, _ *redisexporter.Exporter) {
				fake.InjectQueueReply("NOPERM no permissions", 0)
			},
			wantCountsA: 0,
			wantCountsB: 7,
			wantDropped: 5,
		},
		{
			name: "transient failure on second set remembers first set and skips it on retry",
			events: func() []exporter.ExportableEvent {
				return []exporter.ExportableEvent{usage("s", "a", 5, used), usage("s2", "b", 7, used)}
			},
			setup: func(fake *valkeyfake.Store, _ *redisexporter.Exporter) {
				fake.InjectQueueReply("LOADING the dataset is loading", 5)
				fake.InjectQueueReply("LOADING the dataset is loading", 0)
			},
			wantErr:        redisexporter.ErrBatch,
			wantCountsA:    5,
			wantCountsB:    7,
			wantRemembered: 1,
			retryClean:     true,
		},
		{
			name: "lost EXEC answer that applied settles via GET marker without double-counting",
			events: func() []exporter.ExportableEvent {
				return []exporter.ExportableEvent{usage("s", "a", 5, used)}
			},
			setup: func(fake *valkeyfake.Store, _ *redisexporter.Exporter) {
				fake.InjectLostExec(true, 0)
			},
			wantCountsA:    5,
			wantRemembered: 0,
			retryClean:     false,
		},
		{
			name: "lost EXEC answer that did not apply resends once via GET marker",
			events: func() []exporter.ExportableEvent {
				return []exporter.ExportableEvent{usage("s", "a", 5, used)}
			},
			setup: func(fake *valkeyfake.Store, _ *redisexporter.Exporter) {
				fake.InjectLostExec(false, 0)
			},
			wantCountsA:    5,
			wantRemembered: 0,
			retryClean:     false,
		},
		{
			name: "marker SET refused by ACL falls back cleanly without failing counts",
			events: func() []exporter.ExportableEvent {
				return []exporter.ExportableEvent{usage("s", "a", 5, used)}
			},
			setup: func(fake *valkeyfake.Store, _ *redisexporter.Exporter) {
				fake.Deny("NOPERM User u has no permissions to run the 'set' command", "SET")
			},
			wantCountsA:     5,
			wantMarkerRefus: true,
		},
		{
			name: "MULTI refused by ACL returns ErrTransactionsRefused",
			events: func() []exporter.ExportableEvent {
				return []exporter.ExportableEvent{usage("s", "a", 5, used)}
			},
			setup: func(fake *valkeyfake.Store, _ *redisexporter.Exporter) {
				fake.RejectAll("NOPERM no permissions to run the 'multi' command")
			},
			wantErr: redisexporter.ErrTransactionsRefused,
		},
		{
			name: "MULTI refused after probe does not retry or double-count",
			events: func() []exporter.ExportableEvent {
				return []exporter.ExportableEvent{usage("s", "a", 5, used)}
			},
			setup: func(fake *valkeyfake.Store, _ *redisexporter.Exporter) {
				fake.InjectMultiReply("NOPERM User u has no permissions to run the 'multi' command", 1)
			},
			wantErr:        redisexporter.ErrBatch,
			wantCountsA:    5,
			wantRemembered: 1,
			retryClean:     true,
		},
		{
			name: "hung server hits exporter Timeout instead of waiting forever",
			events: func() []exporter.ExportableEvent {
				return []exporter.ExportableEvent{usage("s", "a", 5, used)}
			},
			setup: func(fake *valkeyfake.Store, exp *redisexporter.Exporter) {
				exp.Timeout = 100 * time.Millisecond

				fake.Inject(valkeyfake.FaultHang, 0)
			},
			wantErr:         context.DeadlineExceeded,
			useShortTimeout: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fake := valkeyfake.Start(t, now)
			exp := &redisexporter.Exporter{
				Dial: dialTo(fake), KeyPrefix: "p", HourlyRetention: time.Hour, Now: now,
			}

			t.Cleanup(func() { assert.NoError(t, exp.Close()) })

			tt.setup(fake, exp)

			logger, _ := slogutil.NewObserver(-8)
			ctx := logctx.With(t.Context(), logger)
			events := tt.events()

			err := exp.Export(ctx, events)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
			}

			assert.Equal(t, tt.wantRemembered, exp.Remembered())

			if tt.retryClean {
				require.NoError(t, exp.Export(ctx, events))
				assert.Zero(t, exp.Remembered())
			}

			assert.Equal(t, tt.wantDropped, exp.Dropped())
			assert.Equal(t, tt.wantMarkerRefus, exp.MarkerRefused())

			hashA, _ := fake.Hash(hourKey("p", "s", used))
			assert.Equal(t, tt.wantCountsA, hashA["a"])

			if tt.wantCountsB > 0 {
				hashB, _ := fake.Hash(hourKey("p", "s2", used))
				assert.Equal(t, tt.wantCountsB, hashB["b"])
			}

			if !tt.useShortTimeout {
				assert.Zero(t, fake.Pending(), "all injected faults consumed")
			}
		})
	}
}
