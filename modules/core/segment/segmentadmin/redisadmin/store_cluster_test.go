package redisadmin_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"log/slog"
	"testing"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin/admintest"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin/redisadmin"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/panicguard"
)

// keyA, keyB and keyC are keys under the prefix of the scans.
const (
	keyA = "p:a"
	keyB = "p:b"
	keyC = "p:c"
)

// panicText is the value of the panic of the callback: it must not reach the error.
const panicText = "boom from the client"

// errStop is what a callback returns to end a scan.
var errStop = errors.New("stop")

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
			seedKey(t, srv, keyA)

			return redisadmin.New(redis.NewClient(&redis.Options{Addr: srv.Addr(), MaxRetries: -1}))
		}},
		{name: "cluster", build: func(t *testing.T) *redisadmin.Store {
			t.Helper()

			nodes := admintest.StartStubCluster(t, 3)
			for i, node := range nodes {
				seedKey(t, node, []string{keyA, keyB, keyC}[i])
			}

			return redisadmin.New(redis.NewClusterClient(&redis.ClusterOptions{Addrs: []string{nodes[0].Addr()}}))
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := tt.build(t)
			t.Cleanup(store.Close)

			err := store.EachKey(t.Context(), "p:", func([]string) error { panic(panicText) })

			require.ErrorIs(t, err, panicguard.ErrPanic)
			require.ErrorContains(t, err, "scan of node 127.0.0.1:")
			assert.NotContains(t, err.Error(), panicText)
		})
	}
}

func seedKey(t *testing.T, srv *admintest.Stub, key string) {
	t.Helper()

	_, err := srv.Seed(t.Context(), key, []string{"m"}, 0)
	require.NoError(t, err)
}

// TestStore_EachKey_firstError: the first error of visit ends the call, visit is not called again, and that error is
// the one returned, on a cluster whose masters are read at the same time.
func TestStore_EachKey_firstError(t *testing.T) {
	t.Parallel()

	nodes := admintest.StartStubCluster(t, 3)

	for i, node := range nodes {
		seedKey(t, node, []string{keyA, keyB, keyC}[i])
	}

	store := redisadmin.New(redis.NewClusterClient(&redis.ClusterOptions{Addrs: []string{nodes[0].Addr()}}))
	t.Cleanup(store.Close)

	// the masters race for the first failure: many calls, so that the gap between the return of visit and the record of
	// its error (where a second master could call visit again) is met
	for range 300 {
		calls := 0

		err := store.EachKey(t.Context(), "p:", func([]string) error {
			calls++

			return errStop
		})

		require.ErrorIs(t, err, errStop)
		require.Equal(t, 1, calls)
	}
}

// TestStore_EachKey_discoveryPanic: a panic of the function that gives the slots of the cluster (code of the caller,
// run before any node is scanned) is the error of the call, and never shows the value of the panic.
func TestStore_EachKey_discoveryPanic(t *testing.T) {
	t.Parallel()

	nodes := admintest.StartStubCluster(t, 2)

	const panicked = "slots failed"

	store := redisadmin.New(redis.NewClusterClient(&redis.ClusterOptions{
		Addrs:        []string{nodes[0].Addr()},
		ClusterSlots: func(context.Context) ([]redis.ClusterSlot, error) { panic(panicked) },
	}))
	t.Cleanup(store.Close)

	calls := 0

	err := store.EachKey(t.Context(), "p:", func([]string) error {
		calls++

		return nil
	})

	require.ErrorIs(t, err, panicguard.ErrPanic)
	assert.NotContains(t, err.Error(), panicked)
	assert.Zero(t, calls)
}

// TestStore_EachKey_secretPanic: the value of a panic is in no error and in no log line.
func TestStore_EachKey_secretPanic(t *testing.T) {
	t.Parallel()

	raw, err := base64.StdEncoding.DecodeString("QUtJQVRFU1RLRVkvc2VjcmV0K3ZhbHVl")
	require.NoError(t, err)

	secret := string(raw)
	srv := admintest.StartStub(t, false)
	seedKey(t, srv, keyA)

	store := redisadmin.New(redis.NewClient(&redis.Options{Addr: srv.Addr(), MaxRetries: -1}))
	t.Cleanup(store.Close)

	var logs bytes.Buffer

	ctx := logctx.With(t.Context(), slog.New(slog.NewTextHandler(&logs, nil)))

	err = store.EachKey(ctx, "p:", func([]string) error { panic(secret) })

	require.ErrorIs(t, err, panicguard.ErrPanic)
	assert.NotContains(t, err.Error(), secret)
	assert.NotContains(t, logs.String(), secret)
	assert.Contains(t, logs.String(), "panicType=string")
}
