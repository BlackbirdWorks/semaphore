package flagdata_test

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagdata"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/polling"
)

// A source that refuses at first and comes back before the start deadline is tried again in time, with the default poll
// interval: the relay is ready, and the start does not fail.
func TestStartup_FailedFirstReadIsRetriedBeforeTheDeadline(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name            string
		backAfter       time.Duration
		wantReady       bool
		wantStartFailed int32
	}{
		{name: "back after twenty seconds", backAfter: 20 * time.Second, wantReady: true},
		{name: "back two seconds before the deadline", backAfter: startBound - 2*time.Second, wantReady: true},
		{name: "back after the deadline", backAfter: startBound + time.Second, wantStartFailed: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				store := newHeldStore(teamIn(nameTeam, "key-a", "a", 1))
				store.down.Store(true)

				deadline := time.Now().Add(startBound)
				src, err := polling.New(&polling.Config{
					Backends:      map[string]polling.Backend{connA: {Store: store, Lister: store}},
					Sources:       []polling.SourceSpec{placeOf(connA, dirSets)},
					DisableJitter: true,
					StartDeadline: deadline,
				})
				require.NoError(t, err)

				var startFailed atomic.Int32

				failed := make(chan struct{})
				cons := flagdata.New(&flagdata.Config{
					Applier:       &recorder{},
					Expected:      []flagsource.Scope{scopeOfPlace(placeOf(connA, dirSets))},
					StartDeadline: deadline,
					OnStartFailed: func(context.Context, error) {
						startFailed.Add(1)
						close(failed)
					},
				})

				ctx, cancel := context.WithCancel(t.Context())
				events := make(chan flagsource.Event)

				var wg sync.WaitGroup

				wg.Go(func() { assert.NoError(t, src.Run(ctx, events)) })
				wg.Go(func() { assert.NoError(t, cons.Run(ctx, events)) })

				back := time.AfterFunc(tt.backAfter, func() { store.down.Store(false) })

				select {
				case <-cons.Ready():
				case <-failed:
				}

				status := cons.Status()

				back.Stop()
				cancel()
				wg.Wait()

				assert.Equal(t, tt.wantReady, status.Ready)
				assert.Equal(t, tt.wantStartFailed, startFailed.Load())
			})
		})
	}
}
