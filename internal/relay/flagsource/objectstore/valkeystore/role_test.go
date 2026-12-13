package valkeystore_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/keysync"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/valkeystore"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/dialtest"
)

const unknownRole = "-ERR unknown command 'ROLE', with args beginning with: \r\n"

const refusedRole = "-NOPERM User flags has no permissions to run the 'role' command\r\n"

// The role of the node that answers is read in the transaction of the probe: the newest flag deleted on a primary is
// gone at the next pass, the same read from a replica (or from a server that refuses ROLE) is held back as it may lag.
func TestStore_Get_RoleOfTheNode(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		wantStale   int
		replica     bool
		roleError   string
		wantHeld    bool
		wantLagging bool
	}{
		{name: "a primary applies the deletion at once"},
		{name: "a replica holds the deletion back", replica: true, wantHeld: true, wantStale: 1, wantLagging: true},
		{
			name: "a server that refuses ROLE is read as one that may lag", roleError: refusedRole, wantHeld: true,
			wantStale: 1, wantLagging: true,
		},
		{
			name: "a server that does not know ROLE is read as one that may lag", roleError: unknownRole, wantHeld: true,
			wantStale: 1, wantLagging: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			stub := dialtest.StartStub(t, nil, nil)
			set := keysync.SetKey(prefixGOFF)

			for key, score := range map[string]int64{prefixGOFF + "a": 1000, prefixGOFF + "b": 2000} {
				stub.Put(key, valA)
				stub.PutMember(set, key, score)
			}

			store := storeOn(t, stub.Address(), nil, func(cfg *valkeystore.Config) {
				cfg.FlagFiles = []valkeystore.FlagFile{{Key: goffKey, Prefix: prefixGOFF}}
			})

			first, err := read(t.Context(), store, goffKey, "")
			require.NoError(t, err)
			assert.Contains(t, string(first.Bytes), `"b"`)

			stub.SetReplica(tt.replica)

			if tt.roleError != "" {
				stub.FailCommand("ROLE", tt.roleError)
			}

			stub.Delete(prefixGOFF + "b")
			stub.DropMember(set, prefixGOFF+"b")

			got, err := read(t.Context(), store, goffKey, first.ETag)

			if tt.wantHeld {
				require.ErrorIs(t, err, objectstore.ErrNotModified)
			} else {
				require.NoError(t, err)
				assert.NotContains(t, string(got.Bytes), `"b"`)
			}

			stats := store.Stats()
			require.Len(t, stats, 1)
			assert.Equal(t, tt.wantStale, stats[0].Stats.StaleFullReads)
			assert.Equal(t, tt.wantLagging, stats[0].Stats.Lagging)
		})
	}
}
