package valkeyadmin_test

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin/admintest"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin/valkeyadmin"
)

// errStopScan is what a page callback returns to end a scan.
var errStopScan = errors.New("stop")

// maker returns the function that makes a store over the client library, for a server at an address.
func maker() func(t *testing.T, addr string) segmentadmin.Store {
	return func(t *testing.T, addr string) segmentadmin.Store {
		t.Helper()

		client, err := valkey.NewClient(valkey.ClientOption{
			InitAddress: []string{addr}, ForceSingleClient: true, DisableCache: true,
		})
		require.NoError(t, err)

		return valkeyadmin.New(client)
	}
}

func TestNewValkey(t *testing.T) {
	t.Parallel()

	admintest.RunStoreCases(t, maker())
}

func TestStore_unlinkFallback(t *testing.T) {
	t.Parallel()

	t.Run("valkey", func(t *testing.T) {
		t.Parallel()

		admintest.RunUnlinkFallback(t, maker())
	})
}

func TestStore_unlinkRefused(t *testing.T) {
	t.Parallel()

	t.Run("valkey", func(t *testing.T) {
		t.Parallel()

		admintest.RunUnlinkRefused(t, maker())
	})
}

func TestStore_serverDown(t *testing.T) {
	t.Parallel()

	t.Run("valkey", func(t *testing.T) {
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
	store := srv.Subject(maker()(t, srv.Addr()))
	t.Cleanup(store.Close)

	_, err := store.Seed(t.Context(), "k:{s}", []string{"a"}, 0)
	require.NoError(t, err)

	_, err = store.SetKeys(t.Context(), []string{keyA})
	require.NoError(t, err)

	stop := errStopScan

	require.ErrorIs(t, store.EachMember(t.Context(), "k:{s}", func([]string) error { return stop }), stop)
	require.ErrorIs(t, store.EachKey(t.Context(), "p:", func([]string) error { return stop }), stop)
}

func TestStore_UnsupportedFormat(t *testing.T) {
	t.Parallel()

	srv := admintest.StartStub(t, false)
	store := srv.Subject(maker()(t, srv.Addr()))
	t.Cleanup(store.Close)

	const (
		lockKey = "k:{s}:lock"
		metaKey = "k:{s}:meta"
		tok     = "tok"
	)

	held, err := store.Lock(t.Context(), lockKey, tok, 1<<30)
	require.NoError(t, err)
	require.True(t, held)

	srv.SeedHash(metaKey, map[string]string{"format": "2"})

	guard := &segmentadmin.Guard{Lock: lockKey, Token: tok}

	_, err = store.WriteMeta(t.Context(), guard, metaKey, &segmentadmin.MetaWrite{
		UpdatedAt: "2026-12-09T14:00:00Z", Layout: "set", Mode: "snapshot", Format: 1,
	})
	require.ErrorIs(t, err, segmentadmin.ErrUnsupportedFormat)

	_, err = store.SetPending(t.Context(), guard, metaKey, "p-1")
	require.ErrorIs(t, err, segmentadmin.ErrUnsupportedFormat)
}
