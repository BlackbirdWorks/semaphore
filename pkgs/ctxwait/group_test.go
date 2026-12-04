package ctxwait_test

import (
	"context"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/pkgs/ctxwait"
)

func TestGroup_Wait(t *testing.T) {
	t.Parallel()

	tests := []struct {
		cause       error
		wantIs      error
		name        string
		wantError   string
		goroutines  int
		release     bool
		endContext  bool
		wantRunning int
	}{
		{name: "an empty group is idle", wantRunning: 0},
		{name: "an empty group ignores a done context", endContext: true, wantRunning: 0},
		{name: "the goroutines return", goroutines: 3, release: true, wantRunning: 0},
		{
			name: "the context ends first", goroutines: 2, endContext: true,
			wantIs: context.Canceled, wantError: "2 goroutine(s) still running: context canceled", wantRunning: 2,
		},
		{
			name:        "the cause is in the error",
			goroutines:  1,
			endContext:  true,
			cause:       assert.AnError,
			wantIs:      assert.AnError,
			wantError:   "1 goroutine(s) still running: " + assert.AnError.Error(),
			wantRunning: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				var group ctxwait.Group

				ctx, cancel := context.WithCancelCause(t.Context())
				defer cancel(nil)

				release := make(chan struct{})

				for range tt.goroutines {
					group.Go(func() { <-release })
				}

				if tt.release {
					close(release)
				}

				if tt.endContext {
					cancel(tt.cause)
				}

				assertWaitError(t, group.Wait(ctx), tt.wantError, tt.wantIs)

				assert.Equal(t, tt.wantRunning, group.Running())

				// the bubble ends when every goroutine returned
				if !tt.release {
					close(release)
				}

				require.NoError(t, group.Wait(t.Context()))
			})
		})
	}
}

// assertWaitError checks the error of Wait: none when wantError is empty, else the text and the cause.
func assertWaitError(t *testing.T, err error, wantError string, wantIs error) {
	t.Helper()

	if wantError == "" {
		require.NoError(t, err)

		return
	}

	require.ErrorIs(t, err, wantIs)
	require.EqualError(t, err, wantError)
}

// A Done with no Add before it is a bug of the caller, which [sync.WaitGroup] panics on too: a count below zero would
// make Wait spin on a channel that is already closed.
func TestGroup_Done_PanicsBelowZero(t *testing.T) {
	t.Parallel()

	var group ctxwait.Group

	assert.Panics(t, group.Done)

	group.Add()
	group.Done()
	assert.Panics(t, group.Done)
}

func TestGroup_AddDone(t *testing.T) {
	t.Parallel()

	var group ctxwait.Group

	group.Add()
	assert.Equal(t, 1, group.Running())

	group.Done()
	assert.Equal(t, 0, group.Running())
	require.NoError(t, group.Wait(t.Context()))
}
