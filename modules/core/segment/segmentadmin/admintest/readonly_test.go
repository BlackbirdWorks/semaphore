package admintest_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin/admintest"
)

// TestFake_ReadOnly: a read-only fake answers its reads and refuses every write with the typed error.
func TestFake_ReadOnly(t *testing.T) {
	t.Parallel()

	fake := admintest.New()
	_, err := fake.Seed(t.Context(), live, []string{member1}, 0)
	require.NoError(t, err)

	fake.ReadOnly()

	_, _, err = fake.Value(t.Context(), live)
	require.NoError(t, err, "a read is answered")

	_, err = fake.Lock(t.Context(), lock, token, time.Minute)
	require.ErrorIs(t, err, segmentadmin.ErrReadOnly)
	require.ErrorIs(t, err, segmentadmin.ErrStore)
	assert.Empty(t, fake.Members(lock), "nothing was written")

	_, err = fake.Renew(t.Context(), lock, token, time.Minute)
	require.ErrorIs(t, err, segmentadmin.ErrReadOnly)

	fake.Close()
}
