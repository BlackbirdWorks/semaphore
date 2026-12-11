//go:build !docker

package dynamostore_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/adapters/dynamostore"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

func newBackend(t *testing.T) (*dynamostore.Store, *dynamoRaw) {
	t.Helper()

	client, table := newClient(t)

	backend, err := dynamostore.New(client, table, dynamostore.WithWait(immediate))
	require.NoError(t, err)

	return backend, &dynamoRaw{api: client, table: table}
}

// TestStore_sharedWriterSuites runs the suites that every store of the writer passes. Not run: the row of a metadata
// key that holds a value of another type (an item of a table is a map of attributes, it has no such state).
func TestStore_sharedWriterSuites(t *testing.T) {
	t.Parallel()

	segmenttest.RunNoChange(t, func(t *testing.T) store.Store {
		t.Helper()

		backend, _ := newBackend(t)

		return backend
	})

	segmenttest.RunDamagedMeta(t, func(t *testing.T) (store.Store, segmenttest.Raw) {
		t.Helper()

		return newBackend(t)
	}, segmenttest.WithoutWrongType())

	// the lock expires by its stored time, which the writer's clock decides: no row waits for a server clock
	segmenttest.RunLockExpiry(t, func(t *testing.T) (store.Store, segmenttest.Raw) {
		t.Helper()

		return newBackend(t)
	}, false)
}
