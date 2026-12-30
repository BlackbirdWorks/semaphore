package redisadmin_test

import (
	"slices"
	"testing"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin/admintest"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin/redisadmin"
)

// TestStore_EachKey_slots: a scan of a cluster is taken as whole only when the slots that the masters say they serve
// cover its keys and hold still.
func TestStore_EachKey_slots(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr error
		fault   func(nodes []*admintest.Stub)
		name    string
		prefix  string
		wantMsg string
		want    []string
	}{
		{name: "the slot of a tagged prefix", prefix: "p:{a}:", want: []string{"p:{a}:1"}},
		{
			name: "CLUSTER NODES refused", prefix: "p:", wantErr: segmentadmin.ErrStore, wantMsg: "CLUSTER NODES",
			fault: func(nodes []*admintest.Stub) { nodes[0].DenyClusterNodes(true) },
		},
		{
			name: "no node has a line of its own", prefix: "p:", wantErr: segmentadmin.ErrSlotsUnknown,
			wantMsg: "use the set layout",
			fault: func(nodes []*admintest.Stub) {
				for _, node := range nodes {
					node.VirtualSlots()
				}
			},
		},
		{
			name: "a slot that only a high tag reaches is uncovered", prefix: "p:",
			wantErr: segment.ErrScanInterrupted, wantMsg: "16383 of 16384",
			fault: func(nodes []*admintest.Stub) { nodes[0].SlotViews("0-42 44-5461") },
		},
		{
			name: "a slot migrates", prefix: "p:", wantErr: segment.ErrScanInterrupted, wantMsg: "migrating",
			fault: func(nodes []*admintest.Stub) { nodes[0].SlotViews("0-5461 [5->-node1]") },
		},
		{
			name: "a node fails its scan", prefix: "p:", wantErr: segmentadmin.ErrStore, wantMsg: "SCAN",
			fault: func(nodes []*admintest.Stub) { nodes[0].FailScan() },
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store, nodes := slotStore(t)
			seedKey(t, nodes[0], "p:{a}:1")

			if tt.fault != nil {
				tt.fault(nodes)
			}

			var got []string

			err := store.EachKey(t.Context(), tt.prefix, func(page []string) error {
				got = append(got, page...)

				return nil
			})

			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				require.ErrorContains(t, err, tt.wantMsg)

				return
			}

			require.NoError(t, err)
			slices.Sort(got)
			assert.Equal(t, tt.want, slices.Compact(got))
		})
	}
}

// TestStore_EachMember_interrupted: a later page that the server redirects, or whose connection ends, interrupts the
// read: the members of the pages before it are not the set.
func TestStore_EachMember_interrupted(t *testing.T) {
	t.Parallel()

	tests := []struct {
		fault   func(node *admintest.Stub)
		name    string
		wantMsg string
	}{
		{
			name: "moved", wantMsg: "MOVED",
			fault: func(node *admintest.Stub) { node.RedirectPages("MOVED 1 127.0.0.1:1") },
		},
		{
			name: "asked", wantMsg: "ASK",
			fault: func(node *admintest.Stub) { node.RedirectPages("ASK 1 127.0.0.1:1") },
		},
		{name: "the connection ends", wantMsg: "SSCAN", fault: func(node *admintest.Stub) { node.HandOverScans(1) }},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store, nodes := slotStore(t)

			for _, node := range nodes {
				_, err := node.Seed(t.Context(), keyA, []string{"a", "b", "c", "d", "e"}, 0)
				require.NoError(t, err)
				tt.fault(node)
			}

			pages := 0

			err := store.EachMember(t.Context(), keyA, func([]string) error {
				pages++

				return nil
			})

			require.ErrorIs(t, err, segment.ErrScanInterrupted)
			require.ErrorContains(t, err, tt.wantMsg)
			assert.Equal(t, 1, pages)
		})
	}
}

// slotStore is a store over a cluster client of three stub masters.
func slotStore(t *testing.T) (*redisadmin.Store, []*admintest.Stub) {
	t.Helper()

	nodes := admintest.StartStubCluster(t, 3)
	store := redisadmin.New(redis.NewClusterClient(&redis.ClusterOptions{
		Addrs: []string{nodes[0].Addr()}, MaxRetries: -1,
	}))
	t.Cleanup(store.Close)

	return store, nodes
}
