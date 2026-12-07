package postgresstore_test

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/testhelpers/pgfake"
)

// TestStore_Get_ReadOfDroppedFileDoesNotAnswerWithTheReplacementsBody: a read that started before the file was dropped
// finishes on the state it held; it must neither answer with the body that the replacing state built nor leave its own
// body for it.
func TestStore_Get_ReadOfDroppedFileDoesNotAnswerWithTheReplacementsBody(t *testing.T) {
	t.Parallel()

	env := newRig(t, pgfake.StampTrigger)
	env.put(flagA, `{"v":"1"}`, baseMs)

	_, err := env.get(t.Context())
	require.NoError(t, err)

	var (
		first   atomic.Bool
		blocked = make(chan struct{})
		release = make(chan struct{})
	)

	// the first statement after this point waits: the read of the old state
	env.srv.Hold(func(ctx context.Context) error {
		if first.CompareAndSwap(false, true) {
			close(blocked)

			select {
			case <-release:
			case <-ctx.Done():
			}
		}

		return nil
	})

	type outcome struct {
		err error
		obj objectstore.Object
	}

	old := make(chan outcome, 1)

	go func() {
		got, getErr := env.store.Get(context.Background(), objectstore.GetRequest{Key: fileKey, Limit: limit})
		old <- outcome{obj: got, err: getErr}
	}()

	<-blocked

	// the file leaves the configuration and comes back: a new state, which reads the newer definition and builds its file
	env.store.Retain(nil)
	env.store.Retain([]string{fileKey})
	env.srv.SetClock(baseMs + 10*minute)
	env.put(flagA, `{"v":"2"}`, baseMs+10*minute)

	fresh, err := read(t.Context(), env.store, fileKey, "")
	require.NoError(t, err)
	assert.JSONEq(t, `{"a":{"v":"2"}}`, string(fresh.Bytes))

	// the table goes back to the first definition, stamped later, before the old read is answered
	env.srv.SetClock(baseMs + 20*minute)
	env.put(flagA, `{"v":"1"}`, baseMs+20*minute)
	close(release)

	got := <-old
	require.NoError(t, got.err)
	assert.JSONEq(t, `{"a":{"v":"1"}}`, string(got.obj.Bytes), "the old read answers for the state it holds")
}
