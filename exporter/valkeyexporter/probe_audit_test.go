package valkeyexporter_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/valkeyexporter"
)

func TestExporter_ProbeReplies(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr   error
		name      string
		denyMulti bool
		denyDisc  bool
	}{
		{name: "multi and discard allowed"},
		{
			name:      "MULTI denied returns transactions refused",
			denyMulti: true,
			wantErr:   valkeyexporter.ErrTransactionsRefused,
		},
		{
			name:     "DISCARD denied returns transactions refused",
			denyDisc: true,
			wantErr:  valkeyexporter.ErrTransactionsRefused,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store, fake := fakeEnv(t)
			if tt.denyMulti {
				fake.Deny("NOPERM User u has no permissions to run the 'multi' command", "MULTI")
			}

			if tt.denyDisc {
				fake.Deny("NOPERM User u has no permissions to run the 'discard' command", "DISCARD")
			}

			exp := hourOnly(store)

			t.Cleanup(func() { assert.NoError(t, exp.Close()) })

			used := now().Add(-time.Minute)
			err := exp.Export(t.Context(), []exporter.ExportableEvent{usage("s", "a", 1, used)})

			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)

				return
			}

			require.NoError(t, err)

			hash, _ := fake.Hash(hourKey("p", "s", hourOf(used)))
			assert.Equal(t, int64(1), hash["a"])
		})
	}
}
