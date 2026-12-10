package redisadmin_test

import (
	"errors"
	"testing"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin/admintest"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin/redisadmin"
)

// maker returns the function that makes a store over the client library, for a server at an address.
func maker() func(t *testing.T, addr string) segmentadmin.Store {
	return func(t *testing.T, addr string) segmentadmin.Store {
		t.Helper()

		return redisadmin.New(redis.NewClient(&redis.Options{Addr: addr, MaxRetries: -1}))
	}
}

func TestNewRedis(t *testing.T) {
	t.Parallel()

	admintest.RunStoreCases(t, func(t *testing.T) segmentadmin.Store {
		t.Helper()

		return maker()(t, admintest.StartStub(t, false).Addr())
	})
}

func TestStore_unlinkFallback(t *testing.T) {
	t.Parallel()

	t.Run("redis", func(t *testing.T) {
		t.Parallel()

		admintest.RunUnlinkFallback(t, maker())
	})
}

func TestStore_unlinkRefused(t *testing.T) {
	t.Parallel()

	t.Run("redis", func(t *testing.T) {
		t.Parallel()

		admintest.RunUnlinkRefused(t, maker())
	})
}

func TestStore_serverDown(t *testing.T) {
	t.Parallel()

	t.Run("redis", func(t *testing.T) {
		t.Parallel()

		admintest.RunServerDown(t, maker())
	})
}

func TestStore_wrongType(t *testing.T) {
	t.Parallel()

	admintest.RunWrongType(t, maker())
}

func TestStore_pageErrors(t *testing.T) {
	t.Parallel()

	srv := admintest.StartStub(t, false)
	store := maker()(t, srv.Addr())
	t.Cleanup(store.Close)

	_, err := store.SAdd(t.Context(), "k:{s}", []string{"a"}, 0)
	require.NoError(t, err)

	_, err = store.SetKeys(t.Context(), []string{"p:a"})
	require.NoError(t, err)

	stop := errStopScan

	require.ErrorIs(t, store.EachMember(t.Context(), "k:{s}", func([]string) error { return stop }), stop)
	require.ErrorIs(t, store.EachKey(t.Context(), "p:", func([]string) error { return stop }), stop)
}

func TestStore_unsupportedClient(t *testing.T) {
	t.Parallel()

	srv := admintest.StartStub(t, false)
	ring := redis.NewRing(&redis.RingOptions{Addrs: map[string]string{"one": srv.Addr()}})
	store := redisadmin.New(ring)

	t.Cleanup(store.Close)

	err := store.EachKey(t.Context(), "p:", func([]string) error { return nil })
	require.ErrorIs(t, err, redisadmin.ErrUnsupportedClient)
}

// errStopScan is what a page callback returns to end a scan.
var errStopScan = errors.New("stop")
