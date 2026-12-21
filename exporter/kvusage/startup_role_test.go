package kvusage_test

import (
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/kvusage"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/testhelpers"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

// TestEngine_Export_StartupRole: a store that is a replica when the exporter connects is only suspected: the first
// flush asks it with one transaction. If it refuses with READONLY the state is entered, with its warning, before the
// rest is sent; if it commits (a writable replica) the rest goes at once and nothing is logged. A store that cannot
// tell its role (ROLE refused) never stops the flush. ROLE is asked once for each connection.
func TestEngine_Export_StartupRole(t *testing.T) {
	t.Parallel()

	const flags = 1_200 // three chunks

	tests := []struct {
		wantErr      error
		role         func() (bool, error)
		name         string
		wantTxs      int64
		wantWarnings int
		wantDebug    int
		wantReadOnly bool
	}{
		{
			name: "a primary", role: func() (bool, error) { return false, nil }, wantTxs: 3,
		},
		{
			name: "a replica: one transaction asks, the flush stops", role: func() (bool, error) { return true, nil },
			wantErr: exporter.ErrReadOnly, wantTxs: 1, wantWarnings: 1, wantReadOnly: true,
		},
		{
			name: "a writable replica: the first write commits, the rest goes, nothing is logged",
			role: func() (bool, error) { return true, nil }, wantTxs: 3,
		},
		{
			name: "ROLE refused: the flush goes on", role: func() (bool, error) { return false, errConnLost },
			wantTxs: 3, wantDebug: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var (
				txs   atomic.Int64
				roles atomic.Int64
			)

			now := time.Date(2099, 6, 15, 12, 0, 0, 0, time.UTC)
			client := newFakeClient()
			client.roleFn = func() (bool, error) {
				roles.Add(1)

				return tt.role()
			}
			client.execFn = func(ops []kvusage.Op) kvusage.TxResult {
				txs.Add(1)

				if tt.wantReadOnly {
					return readOnlyResult(ops)
				}

				client.apply(ops)

				return kvusage.TxResult{ExecElems: make([]error, len(ops))}
			}

			logger, logs := slogutil.NewObserver(-8)
			ctx := logctx.With(t.Context(), logger)
			eng := kvusage.New()
			cfg := testConfig(client, now)
			events := asEvents(flagEvents(now, 0, flags)...)

			err := eng.Export(ctx, cfg, events)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
			}

			assert.Equal(t, tt.wantTxs, txs.Load(), "transactions sent")
			assert.Equal(t, tt.wantReadOnly, eng.ReadOnly())
			assert.Equal(t, tt.wantWarnings, logs.FilterMessageSnippet("read-only endpoint").Len())
			assert.Zero(t, logs.FilterMessageSnippet("accepts writes again").Len(), "no end of a state")
			assert.Equal(t, tt.wantDebug, logs.FilterMessageSnippet("could not read the role").Len())

			testhelpers.LogError(t, eng.Export(ctx, cfg, events))

			assert.Equal(t, int64(1), roles.Load(), "ROLE is asked once for a connection")
			assert.Equal(t, tt.wantWarnings, logs.FilterMessageSnippet("read-only endpoint").Len(), "no second warning")
		})
	}
}
