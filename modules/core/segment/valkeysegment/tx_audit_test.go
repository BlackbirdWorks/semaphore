package valkeysegment_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/valkeysegment"
)

func TestClusterPlainAndInnerNoPermDoNotDisableTx(t *testing.T) {
	t.Parallel()

	const nopermMsg = "-NOPERM User has no permissions to run this command\r\n"

	tests := []struct {
		name      string
		setup     func(primary, replica *stubServer)
		lookups   []segment.Lookup
		wantTx    bool
		wantError bool
	}{
		{
			name: "plain EXISTS NOPERM on member key keeps transaction mode enabled",
			setup: func(primary, replica *stubServer) {
				primary.refuseWith("EXISTS", nopermMsg)
				replica.refuseWith("EXISTS", nopermMsg)
			},
			lookups:   []segment.Lookup{lk(segFlags, idAlice)},
			wantTx:    true,
			wantError: true,
		},
		{
			name: "inner SMISMEMBER NOPERM inside EXEC keeps transaction mode enabled",
			setup: func(primary, replica *stubServer) {
				primary.refuseWith("SMISMEMBER", nopermMsg)
				replica.refuseWith("SMISMEMBER", nopermMsg)
			},
			lookups:   []segment.Lookup{lk(segBeta, idAlice)},
			wantTx:    true,
			wantError: true,
		},
		{
			name: "MULTI NOPERM disables transaction mode",
			setup: func(primary, replica *stubServer) {
				primary.refuseWith(cmdMULTI, nopermMsg)
				replica.refuseWith(cmdMULTI, nopermMsg)
			},
			lookups: []segment.Lookup{lk(segBeta, idAlice)},
			wantTx:  false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			primary, replica := loaded(t), loaded(t)
			serveCluster(t, primary, replica)
			tt.setup(primary, replica)

			opt := primary.clientOption()

			prov, err := valkeysegment.Dial(opt, atomicOptions(nil))
			require.NoError(t, err)
			//nolint:errcheck // best-effort cleanup in test teardown
			t.Cleanup(func() { _ = prov.Shutdown(context.Background()) })

			require.True(t, prov.Status().Transaction, "transaction mode must start enabled")

			err = prov.Contains(context.Background(), tt.lookups)
			if tt.wantError {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}

			assert.Equal(t, tt.wantTx, prov.Status().Transaction)
		})
	}
}
