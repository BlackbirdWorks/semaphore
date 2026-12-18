package dynamostore_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
)

// A read of a file that is in flight when Retain drops the file finishes on the set it holds, after the file came
// back and read the table again on a set of its own. What it finishes with must not reach the store: the file that
// came back serves its own content, with its own ETag, for every pass after.
func TestStore_Retain_OrphanedPassLeavesNoState(t *testing.T) {
	t.Parallel()

	env := newDeltaEnv(t)
	env.put(t, flagItem(deltaFileKey, "a", "old", at(updBase), 0))

	store := env.storeOn(t)
	req := objectstore.GetRequest{Key: deltaKey, Limit: bodyLimit}

	// the first pass reads the table ("old") and is held before it commits
	gate := env.spy.holdNextAnswer()
	orphan := make(chan error, 1)

	go func() {
		_, err := store.Get(t.Context(), req)
		orphan <- err
	}()

	<-gate.reached

	// the file leaves the configuration and comes back, and the table has changed
	store.Retain(nil)
	store.Retain([]string{deltaKey})
	env.put(t, flagItem(deltaFileKey, "a", "new", at(updBase+1), 0))

	fresh, err := store.Get(t.Context(), req)
	require.NoError(t, err)
	require.Equal(t, map[string]string{"a": "new"}, decode(t, fresh.Bytes))

	// the orphaned pass ends now
	close(gate.release)
	require.NoError(t, <-orphan)

	// the file serves what the new set holds, and an unchanged pass is not modified for its ETag
	again, err := store.Get(t.Context(), req)
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"a": "new"}, decode(t, again.Bytes))
	assert.Equal(t, fresh.ETag, again.ETag)

	req.ETag = fresh.ETag
	_, err = store.Get(t.Context(), req)
	require.ErrorIs(t, err, objectstore.ErrNotModified)
}
