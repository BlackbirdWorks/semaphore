package redisadmin_test

import (
	"testing"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin/admintest"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin/redisadmin"
	"github.com/blackbirdworks/semaphore/pkgs/panicguard"
)

// panicSecret is in the value of the panic of the callback: it must not reach the error.
const panicSecret = "panic-value-with-a-secret"

// TestStore_EachKey_panic: a panic while a master is scanned (go-redis runs the masters in goroutines of its own, which
// no caller could recover) is the error of the scan, which names the node and never shows the value of the panic.
func TestStore_EachKey_panic(t *testing.T) {
	t.Parallel()

	tests := []struct {
		build func(t *testing.T) *redisadmin.Store
		name  string
	}{
		{name: "one node", build: func(t *testing.T) *redisadmin.Store {
			t.Helper()

			srv := admintest.StartStub(t, false)
			seedKey(t, srv, "p:a")

			return redisadmin.New(redis.NewClient(&redis.Options{Addr: srv.Addr(), MaxRetries: -1}))
		}},
		{name: "cluster", build: func(t *testing.T) *redisadmin.Store {
			t.Helper()

			nodes := admintest.StartStubCluster(t, 3)
			for i, node := range nodes {
				seedKey(t, node, []string{"p:a", "p:b", "p:c"}[i])
			}

			return redisadmin.New(redis.NewClusterClient(&redis.ClusterOptions{Addrs: []string{nodes[0].Addr()}}))
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := tt.build(t)
			t.Cleanup(store.Close)

			err := store.EachKey(t.Context(), "p:", func([]string) error { panic(panicSecret) })

			require.ErrorIs(t, err, panicguard.ErrPanic)
			require.ErrorContains(t, err, "scan of node 127.0.0.1:")
			assert.NotContains(t, err.Error(), panicSecret)
		})
	}
}

func seedKey(t *testing.T, srv *admintest.Stub, key string) {
	t.Helper()

	_, err := srv.Seed(t.Context(), key, []string{"m"}, 0)
	require.NoError(t, err)
}
