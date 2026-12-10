package valkeystore_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin/admintest"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/adapters/valkeystore"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/segmentstest"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

func clientOf(t *testing.T, addr string) valkey.Client {
	t.Helper()

	client, err := valkey.NewClient(valkey.ClientOption{
		InitAddress: []string{addr}, DisableCache: true, ForceSingleClient: true,
	})
	require.NoError(t, err)

	t.Cleanup(client.Close)

	return client
}

func TestStore_contract(t *testing.T) {
	t.Parallel()

	srv := admintest.StartStub(t, false)

	segmentstest.RunContract(t, func(t *testing.T) store.Store {
		t.Helper()

		st, err := valkeystore.New(clientOf(t, srv.Addr()))
		require.NoError(t, err)

		return st
	})
}

func TestNew(t *testing.T) {
	t.Parallel()

	st, err := valkeystore.New(nil)
	require.ErrorIs(t, err, valkeystore.ErrNilClient)
	assert.Nil(t, st)
}
