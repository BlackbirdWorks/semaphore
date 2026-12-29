package segmentadmin_test

import (
	"context"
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

				var got []string

				err := segmentadmin.ReadScan(t.Context(), func() error {
					got = nil

					return eachKey(context.WithoutCancel(t.Context()), "p:", func(page []string) error {
						got = append(got, page...)

						return nil
					})
				})

				require.ErrorIs(t, err, tt.wantErr)

				if tt.wantErr != nil {
					assert.ErrorContains(t, err, "call again")

					return
				}

				slices.Sort(got)
				assert.Equal(t, tt.want, got)
			})
		}
	}
}
