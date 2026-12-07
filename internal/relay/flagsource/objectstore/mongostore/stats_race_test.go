package mongostore_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestMongoStore_Stats_ConcurrentWithPasses: Stats is read while passes run, one of them held at its read of the
// documents (after the state of the file was written). Under -race an unlocked read of the state of the file fails
// here.
func TestMongoStore_Stats_ConcurrentWithPasses(t *testing.T) {
	t.Parallel()

	const passes = 12

	env := newDeltaEnv(t)
	store := env.storeOn(t)
	env.srv.SetClock(serverNow)
	env.srv.Set(database, collection, stamped(1, "a", serverNow-1000))

	var (
		once    sync.Once
		reached = make(chan struct{})
		release = make(chan struct{})
	)

	env.srv.Hold(func(ctx context.Context) error {
		commands := env.srv.Commands()
		if commands[len(commands)-1] != findCommand {
			return nil
		}

		once.Do(func() {
			close(reached)

			select {
			case <-release:
			case <-ctx.Done():
			}
		})

		return nil
	})

	done := make(chan error, 1)

	go func() {
		for range passes {
			// every pass is a full read with a question to the server: the state of the file is written at each
			env.advance(11 * time.Minute)

			_, err := read(t.Context(), store, keyFlags, "")
			if err != nil {
				done <- err

				return
			}
		}

		done <- nil
	}()

	select {
	case <-reached:
	case <-time.After(waitBound):
		require.FailNow(t, "the read did not reach the server")
	}

	seen := 0

	for range passes * 10 {
		seen += len(store.Stats())
	}

	close(release)

	finished := false
	for !finished {
		select {
		case err := <-done:
			require.NoError(t, err)

			finished = true
		default:
			seen += len(store.Stats())
		}
	}

	assert.Len(t, store.Stats(), 1)
	assert.Positive(t, seen, "the file is listed while the passes run")
}
