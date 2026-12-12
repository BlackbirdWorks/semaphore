package valkeyadmin_test

import (
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin/admintest"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin/valkeyadmin"
)

// keyA is a key under the prefix of the scans.
const (
	keyA = "p:a"
	keyB = "p:b"
	keyC = "p:c"
)

// clusterStore is a store over a cluster client of three stub masters; each master holds the keys named for it.
func clusterStore(t *testing.T, keys [][]string) (*valkeyadmin.Store, []*admintest.Stub) {
	t.Helper()

	nodes := admintest.StartStubCluster(t, len(keys))

	for i, node := range nodes {
		for _, key := range keys[i] {
			_, err := node.Seed(t.Context(), key, []string{"m"}, 0)
			require.NoError(t, err)
		}
	}

	client, err := valkey.NewClient(valkey.ClientOption{InitAddress: []string{nodes[0].Addr()}, DisableCache: true})
	require.NoError(t, err)

	store := valkeyadmin.New(client)
	t.Cleanup(store.Close)

	return store, nodes
}

func TestStore_EachKey_cluster(t *testing.T) {
	t.Parallel()

	keys := [][]string{{keyA, keyB}, {keyC}, {"p:d", "p:e"}}

	tests := []struct {
		visitErr  error
		wantErr   error
		name      string
		want      []string
		wantCalls int
	}{
		{name: "every master is read", want: []string{keyA, keyB, keyC, "p:d", "p:e"}, wantCalls: 3},
		{name: "an error of visit ends the call once", visitErr: errStopScan, wantErr: errStopScan, wantCalls: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store, _ := clusterStore(t, keys)

			var (
				got   []string
				calls int
			)

			err := store.EachKey(t.Context(), "p:", func(page []string) error {
				calls++

				if tt.visitErr != nil {
					return tt.visitErr
				}

				got = append(got, page...)

				return nil
			})

			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
			}

			slices.Sort(got)
			assert.Equal(t, tt.want, got)
			assert.Equal(t, tt.wantCalls, calls)
		})
	}
}

// TestStore_EachKey_nodeError: a node that fails ends the scan of the others (they are held by their server, and would
// never end otherwise); the call returns that error once and visit is not called.
func TestStore_EachKey_nodeError(t *testing.T) {
	t.Parallel()

	store, nodes := clusterStore(t, [][]string{{keyA}, {keyB}, {keyC}})

	nodes[0].FailScan()
	nodes[1].HoldScan(t)
	nodes[2].HoldScan(t)

	calls := 0

	err := store.EachKey(t.Context(), "p:", func([]string) error {
		calls++

		return nil
	})

	require.ErrorIs(t, err, segmentadmin.ErrStore)
	require.ErrorContains(t, err, "SCAN")
	assert.Zero(t, calls)

	scans := make([]int, len(nodes))

	for i, node := range nodes {
		scans[i] = node.Commands("SCAN")
	}

	assert.Equal(t, []int{1, 0, 0}, scans, "the held nodes never ran their scan")
}
