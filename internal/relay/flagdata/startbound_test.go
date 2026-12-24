package flagdata_test

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagdata"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/polling"
)

// A first pull that the start deadline cut or ended says so, whichever of the timer of the bound and the pass of the
// read that the deadline cut the run handles first.
func TestConsumer_Run_StartTimedOutInBothOrders(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name              string
		passFirst         bool
		stopped           bool // the pass is handled by a run that was stopped
		wantReady         bool
		wantStartTimedOut bool
	}{
		{name: "the timer of the bound first", wantReady: true, wantStartTimedOut: true},
		{name: "the pass of the cut read first", passFirst: true, wantReady: true, wantStartTimedOut: true},
		{name: "a stopped run records no start timeout", stopped: true, wantReady: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				cons := flagdata.New(&flagdata.Config{
					Applier:       &recorder{},
					Now:           newFakeClock().Now,
					StartDeadline: time.Now().Add(startBound),
				})
				events := make(chan flagsource.Event, 1)

				if tt.stopped {
					time.Sleep(startBound)

					ctx, cancel := context.WithCancel(t.Context())
					cancel()

					event := pass()
					cons.Handle(ctx, &event)

					status := cons.Status()
					assert.Equal(t, tt.wantReady, status.Ready)
					assert.Equal(t, tt.wantStartTimedOut, status.StartTimedOut)

					return
				}

				if tt.passFirst {
					events <- pass()
				}

				time.Sleep(startBound) // the deadline passes

				ctx, cancel := context.WithCancel(t.Context())
				done := make(chan error, 1)

				go func() { done <- cons.Run(ctx, events) }()

				if !tt.passFirst {
					synctest.Wait()

					events <- pass()
				}

				synctest.Wait()

				status := cons.Status()

				cancel()
				require.NoError(t, <-done)

				assert.Equal(t, tt.wantReady, status.Ready)
				assert.Equal(t, tt.wantStartTimedOut, status.StartTimedOut)
			})
		})
	}
}

// With the real polling source and a store that never answers, a relay that can be ready at the bound says that the
// start timed out, whatever the scheduler does: the cut read and the timer of the bound are due at the same instant, so
// each row runs many times.
func TestStartup_ReadyAtTheBoundSaysStartTimedOut(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// restored seeds the consumer with what an earlier run read, so its source need not answer
		restored          bool
		wantReady         bool
		wantStartTimedOut bool
		wantStartFailed   int32
	}{
		{name: "a flags block alone: no source is waited for", wantReady: true, wantStartTimedOut: true},
		{name: "a source restored from the cache directory", restored: true, wantReady: true, wantStartTimedOut: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				var restored []*flagdata.Restored

				if tt.restored {
					healthy := newHeldStore(teamIn(nameTeam, "key-a", "a", 1))
					first := startUp(t, map[string]*heldStore{connA: healthy},
						[]polling.SourceSpec{placeOf(connA, dirSets)})
					first.stop()

					require.NotEmpty(t, first.written)

					restored = []*flagdata.Restored{restoredOf(first.written[len(first.written)-1])}
				}

				for range 100 {
					hung := newHeldStore(teamIn(nameTeam, "key-a", "a", 1))
					hung.delay.Store(int64(time.Hour))

					rig := startHung(t, hung, tt.restored, restored)

					time.Sleep(startBound)
					synctest.Wait()

					status := rig.cons.Status()
					rig.stop()

					require.Equal(t, tt.wantReady, status.Ready)
					require.Equal(t, tt.wantStartTimedOut, status.StartTimedOut)
					require.Equal(t, tt.wantStartFailed, rig.startFailed.Load())
				}
			})
		})
	}
}
