package segmentadmin_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin/admintest"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin/redisadmin"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin/valkeyadmin"
)

// keyScan is the scan of the keys of a store.
type keyScan func(ctx context.Context, prefix string, visit func(keys []string) error) error

func valkeyClusterScan(t *testing.T, addr string) keyScan {
	t.Helper()

	client, err := valkey.NewClient(valkey.ClientOption{InitAddress: []string{addr}, DisableCache: true})
	require.NoError(t, err)

	store := valkeyadmin.New(client)
	t.Cleanup(store.Close)

	return store.EachKey
}

func redisClusterScan(t *testing.T, addr string) keyScan {
	t.Helper()

	store := redisadmin.New(redis.NewClusterClient(&redis.ClusterOptions{Addrs: []string{addr}, MaxRetries: -1}))
	t.Cleanup(store.Close)

	return store.EachKey
}

// TestReadScan_slotsMove pins that a scan of the keys of a cluster during which a slot changes its owner, or with a
// slot that migrates or is served by no scanned master, is never taken as whole.
func TestReadScan_slotsMove(t *testing.T) {
	t.Parallel()

	// the shares of the first two of three masters, and the same with the slot 5461 moved from the first to the second
	const (
		first, second            = "0-5461", "5462-10922"
		firstAfter, secondAfter  = "0-5460", "5461-10922"
		migrating, neverCovering = "0-5461 [93->-node1]", "0-100"
	)

	whole := []string{"p:a", "p:b", "p:c"}
	flapping := func(a, b string) []string {
		return []string{a, b, a, b, a, b, a}
	}

	tests := []struct {
		wantErr error
		fault   func(nodes []*admintest.Stub)
		name    string
		views   [2][]string // of the first two masters, one for each read of the slots
		want    []string
	}{
		{name: "the slots stay", want: whole},
		{
			name:  "a slot moves during one scan",
			views: [2][]string{{first, firstAfter}, {second, secondAfter}},
			want:  whole,
		},
		{
			name:    "a slot moves during every scan",
			views:   [2][]string{flapping(first, firstAfter), flapping(second, secondAfter)},
			wantErr: segment.ErrScanInterrupted,
		},
		{name: "a slot is migrating", views: [2][]string{{migrating}}, wantErr: segment.ErrScanInterrupted},
		{
			name: "slots that no scanned master serves", views: [2][]string{{neverCovering}},
			wantErr: segment.ErrScanInterrupted,
		},
		{
			name:  "a slot moved away and back during one scan",
			fault: func(nodes []*admintest.Stub) { nodes[0].Epochs("1", "4") },
			want:  whole,
		},
		{
			name:    "a slot moves away and back during every scan",
			fault:   func(nodes []*admintest.Stub) { nodes[0].Epochs("1", "4", "6", "8", "10", "12", "14") },
			wantErr: segment.ErrScanInterrupted,
		},
		{
			name: "a topology that names no asked server",
			fault: func(nodes []*admintest.Stub) {
				for _, node := range nodes {
					node.VirtualSlots()
				}
			},
			wantErr: segmentadmin.ErrSlotsUnknown,
		},
		{
			name: "CLUSTER NODES refused",
			fault: func(nodes []*admintest.Stub) {
				for _, node := range nodes {
					node.DenyClusterNodes(true)
				}
			},
			wantErr: segmentadmin.ErrStore,
		},
	}

	stores := map[string]func(*testing.T, string) keyScan{
		"valkey": valkeyClusterScan, "redis": redisClusterScan,
	}

	for kind, open := range stores {
		for _, tt := range tests {
			t.Run(kind+", "+tt.name, func(t *testing.T) {
				t.Parallel()

				nodes := admintest.StartStubCluster(t, 3)
				for i, key := range whole {
					_, err := nodes[i].Seed(t.Context(), key, []string{"m"}, 0)
					require.NoError(t, err)
				}

				eachKey := open(t, nodes[0].Addr())
				for i, views := range tt.views {
					nodes[i].SlotViews(views...)
				}

				if tt.fault != nil {
					tt.fault(nodes)
				}

				got, err := readKeys(t, eachKey)
				require.ErrorIs(t, err, tt.wantErr)
				assertSlotRead(t, err, got, tt.want)
			})
		}
	}
}

// readKeys reads the keys under "p:" as a caller of a scan does, in order.
func readKeys(t *testing.T, eachKey keyScan) ([]string, error) {
	t.Helper()

	var got []string

	err := segmentadmin.ReadScan(t.Context(), func() error {
		got = nil

		return eachKey(context.WithoutCancel(t.Context()), "p:", func(page []string) error {
			got = append(got, page...)

			return nil
		})
	})

	slices.Sort(got)

	if err != nil {
		return got, fmt.Errorf("read the keys: %w", err)
	}

	return got, nil
}

// assertSlotRead asserts the keys of a whole read, or the advice of an interrupted one.
func assertSlotRead(t *testing.T, err error, got, want []string) {
	t.Helper()

	if errors.Is(err, segment.ErrScanInterrupted) {
		assert.ErrorContains(t, err, "call again")

		return
	}

	if err == nil {
		assert.Equal(t, want, got)
	}
}

// TestReadScan_standalone pins that a scan of the keys of a server that is not a cluster asks nothing about slots, so
// it needs no right for it.
func TestReadScan_standalone(t *testing.T) {
	t.Parallel()

	tests := []struct {
		open         func(*testing.T, string) keyScan
		name         string
		want         []string
		wantCommands int // CLUSTER NODES or any other CLUSTER command that reads the slots
	}{
		{name: "valkey-go standalone", open: valkeyStandaloneScan, want: []string{"s:a"}},
		{name: "go-redis standalone", open: redisStandaloneScan, want: []string{"s:a"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := admintest.StartStub(t, false)
			srv.DenyClusterNodes(true)

			_, err := srv.Seed(t.Context(), "s:a", []string{"m"}, 0)
			require.NoError(t, err)

			eachKey := tt.open(t, srv.Addr())
			asked := srv.Commands("CLUSTER")

			var got []string

			err = eachKey(t.Context(), "s:", func(page []string) error {
				got = append(got, page...)

				return nil
			})
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
			assert.Equal(t, tt.wantCommands, srv.Commands("CLUSTER")-asked)
		})
	}
}

func valkeyStandaloneScan(t *testing.T, addr string) keyScan {
	t.Helper()

	client, err := valkey.NewClient(valkey.ClientOption{
		InitAddress: []string{addr}, DisableCache: true, ForceSingleClient: true,
	})
	require.NoError(t, err)

	store := valkeyadmin.New(client)
	t.Cleanup(store.Close)

	return store.EachKey
}

func redisStandaloneScan(t *testing.T, addr string) keyScan {
	t.Helper()

	store := redisadmin.New(redis.NewClient(&redis.Options{Addr: addr, MaxRetries: -1}))
	t.Cleanup(store.Close)

	return store.EachKey
}

// TestStore_EachKey_learnsTheOwner pins that a scan of a cluster view that misses a slot asks for a key in it, also
// for a slot that only a high hash tag reaches, so that the client learns who serves it.
func TestStore_EachKey_learnsTheOwner(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr   error
		name      string
		share     string // the slots of the first of three masters
		wantAsked int
	}{
		{name: "slot 43", share: "0-42 44-5461", wantErr: segment.ErrScanInterrupted, wantAsked: 1},
		{
			name: "a slot migrates and none is uncovered", share: "0-5461 [5->-node1]",
			wantErr: segment.ErrScanInterrupted, wantAsked: 0,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			nodes := admintest.StartStubCluster(t, 3)
			eachKey := valkeyClusterScan(t, nodes[0].Addr())
			nodes[0].SlotViews(tt.share)

			err := eachKey(t.Context(), "p:", func([]string) error { return nil })
			require.ErrorIs(t, err, tt.wantErr)
			assert.Equal(t, tt.wantAsked, nodes[0].Commands("EXISTS"))
		})
	}
}

// TestStore_scanConnectionWait pins that a scan gives up with its context while the pool of the client has no
// connection for it.
func TestStore_scanConnectionWait(t *testing.T) {
	t.Parallel()

	nothing := func([]string) error { return nil }

	tests := []struct {
		scan    func(ctx context.Context, store *valkeyadmin.Store) error
		wantErr error
		name    string
	}{
		{
			name: "members of a set", wantErr: context.Canceled,
			scan: func(ctx context.Context, store *valkeyadmin.Store) error {
				return store.EachMember(ctx, "k", nothing)
			},
		},
		{
			name:    "keys of a prefix",
			wantErr: context.Canceled,
			scan: func(ctx context.Context, store *valkeyadmin.Store) error {
				return store.EachKey(ctx, "p:", nothing)
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := admintest.StartStub(t, false)

			client, err := valkey.NewClient(valkey.ClientOption{
				InitAddress: []string{srv.Addr()}, DisableCache: true, ForceSingleClient: true, BlockingPoolSize: 1,
			})
			require.NoError(t, err)

			store := valkeyadmin.New(client)
			t.Cleanup(store.Close)

			_, release := client.Dedicate() // the only connection of the pool
			t.Cleanup(release)              // before the store is closed

			ctx, cancel := context.WithCancel(t.Context())
			cancel()

			require.ErrorIs(t, tt.scan(ctx, store), tt.wantErr)
		})
	}
}
