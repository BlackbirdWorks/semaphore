package usagetest_test

import (
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/sdk/v1/usage"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/usagetest"
)

func TestStore_Contract(t *testing.T) {
	t.Parallel()

	usagetest.RunStoreContract(t, func(*testing.T) (usage.Store, usagetest.Seeder) {
		store := usagetest.NewStore()

		return store, store
	})
}

func TestStore_FailWith(t *testing.T) {
	t.Parallel()

	boom := errors.New("boom")
	store := usagetest.NewStore()
	at := time.Date(2099, 6, 15, 9, 0, 0, 0, time.UTC)
	store.FailWith(boom)

	_, err := store.Counts(t.Context(), "s", usage.Hourly, at, at.Add(time.Hour), nil)
	require.ErrorIs(t, err, boom)

	_, err = store.LastUsed(t.Context(), "s", nil)
	require.ErrorIs(t, err, boom)

	_, err = store.Scan(t.Context(), "s", at, usage.Page{})
	require.ErrorIs(t, err, boom)

	store.FailWith(nil)

	_, err = store.LastUsed(t.Context(), "s", nil)
	require.NoError(t, err)
}

func TestStore_ConcurrentUse(t *testing.T) {
	t.Parallel()

	store := usagetest.NewStore()
	at := time.Date(2099, 6, 15, 9, 0, 0, 0, time.UTC)

	var wg sync.WaitGroup

	for range 32 {
		wg.Go(func() {
			store.Add(usage.Flag{FlagSet: "s", Key: "f"}, at, 1)

			_, err := store.Counts(t.Context(), "s", usage.Hourly, at, at.Add(time.Hour), []string{"f"})
			assert.NoError(t, err)
		})
	}

	wg.Wait()

	got, err := store.Counts(t.Context(), "s", usage.Hourly, at, at.Add(time.Hour), []string{"f"})
	require.NoError(t, err)
	assert.Equal(t, int64(32), got[0].Buckets[0].Count)
}
