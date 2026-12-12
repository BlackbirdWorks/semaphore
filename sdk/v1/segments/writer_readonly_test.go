package segments_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/segmentstest"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

// readOnlyStore refuses the lock as a replica does, and counts the tries.
type readOnlyStore struct {
	store.Store

	locks int
}

func (r *readOnlyStore) Lock(context.Context, *store.Ref, string, time.Duration) (bool, error) {
	r.locks++

	return false, fmt.Errorf("lock: %w", segments.ErrReadOnly)
}

// TestWriter_readOnlyIsNotRetried: a read-only endpoint does not become writable in a moment: one LOCK, no pause.
func TestWriter_readOnlyIsNotRetried(t *testing.T) {
	t.Parallel()

	backend := &readOnlyStore{Store: segmentstest.NewMemory()}
	waits := 0

	writer := newWriter(t, backend)

	ctx := segmentstest.WithWait(t.Context(), func(context.Context, time.Duration) error {
		waits++

		return nil
	})

	_, err := writer.Add(ctx, segVIP, []string{"a"})
	require.ErrorIs(t, err, segments.ErrReadOnly)
	assert.Equal(t, [2]int{1, 0}, [2]int{backend.locks, waits})
}
