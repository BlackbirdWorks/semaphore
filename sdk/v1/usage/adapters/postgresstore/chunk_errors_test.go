package postgresstore_test

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/sdk/v1/usage/adapters/postgresstore"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
)

// A statement of a later chunk of keys that is refused ends the whole call with the class of the failure, and
// nothing of the error of the driver is kept.
func TestStore_LaterChunkFails(t *testing.T) {
	t.Parallel()

	keys := make([]string, 1001)
	for i := range keys {
		keys[i] = fmt.Sprintf("key-%04d", i)
	}

	tests := []struct {
		call func(reader *postgresstore.Store) error
		name string
	}{
		{name: "counts", call: func(reader *postgresstore.Store) error {
			_, err := reader.Counts(t.Context(), flagSetName, store.Hour, hourStart(1), hourStart(2), keys)

			return fmt.Errorf("counts: %w", err)
		}},
		{name: "last used", call: func(reader *postgresstore.Store) error {
			_, err := reader.LastUsed(t.Context(), flagSetName, keys)

			return fmt.Errorf("last used: %w", err)
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fake := newStub(reply{}, reply{err: errRefused})

			err := tt.call(newStore(t, fake, newClock(at())))
			require.ErrorIs(t, err, store.ErrUnavailable)
			assert.NotContains(t, err.Error(), "secret-host")
			assert.Len(t, fake.calls, 2, "the call stops at the failing chunk")
		})
	}
}
