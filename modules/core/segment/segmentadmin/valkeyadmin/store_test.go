package valkeyadmin_test

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin/admintest"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin/valkeyadmin"
)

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

	admintest.RunStoreCases(t, func(t *testing.T) segmentadmin.Store {
		t.Helper()

		return maker()(t, admintest.StartStub(t, false).Addr())
	})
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
