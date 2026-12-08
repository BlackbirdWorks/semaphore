package flagdata_test

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagdata"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
)

// panicFirstApplier panics on its first Submit and records the others.
type panicFirstApplier struct {
	*recorder

	calls atomic.Int64
}

func (a *panicFirstApplier) Submit(content *flagruntime.Content) {
	if a.calls.Add(1) == 1 {
		panic("the applier panics")
	}

	a.recorder.Submit(content)
}

// A panic while one source event is handled rolls back that pass so a plain pass retries applying the
// unapplied content, and subsequent updates continue applying normally.
func TestConsumer_Run_AnEventThatPanicsIsDropped(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name                 string
		wantCalls            int64
		wantApplied          int
		sendUpdateAfterRetry bool
	}{
		{
			name:        "plain retry pass applies rolled-back content",
			wantCalls:   2,
			wantApplied: 1,
		},
		{
			name:                 "retry pass plus follow-up update both apply",
			sendUpdateAfterRetry: true,
			wantCalls:            3,
			wantApplied:          2,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			applier := &panicFirstApplier{recorder: &recorder{}}
			cons := flagdata.New(&flagdata.Config{Applier: applier, Now: newFakeClock().Now})
			events := make(chan flagsource.Event)

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			done := make(chan error, 1)

			go func() { done <- cons.Run(ctx, events) }()

			wait, stopWait := context.WithTimeout(t.Context(), 10*time.Second)
			defer stopWait()

			send := func(event flagsource.Event) {
				select {
				case events <- event:
				case <-wait.Done():
					require.Fail(t, "the consumer did not take the event")
				}
			}

			send(setEvent(setOne, setNoName, map[string]string{fileA: flagFile(1)}))
			send(pass(setOne))
			require.NoError(t, cons.Await(wait, 1), "the waiter of the pass that panicked is released")

			// A plain pass without another KindSet event retries submitting the unapplied content.
			send(pass(setOne))
			require.NoError(t, cons.Await(wait, 2))

			if tt.sendUpdateAfterRetry {
				send(setEvent(setOne, setNoName, map[string]string{fileA: flagFile(2)}))
				send(pass(setOne))
				require.NoError(t, cons.Await(wait, 3))
			}

			assert.Equal(t, tt.wantCalls, applier.calls.Load())
			assert.Len(t, applier.all(), tt.wantApplied)

			cancel()
			require.NoError(t, <-done)
		})
	}
}

// A panic inside OnGeneration after Submit has succeeded keeps the submitted generation committed so the next
// update advances to generation 2 rather than colliding on generation 1, while leaving the generation unsaved
// so the next pass retries persistence.
func TestConsumer_Run_OnGenerationPanicKeepsGeneration(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name             string
		wantGenerations  []uint64
		wantSavedNumbers []uint64
		wantOnGenCalls   int64
		sendSecondUpdate bool
	}{
		{
			name:             "plain retry pass persists unsaved generation 1",
			wantOnGenCalls:   2,
			wantGenerations:  []uint64{1},
			wantSavedNumbers: []uint64{1},
		},
		{
			name:             "subsequent update advances generation to 2 instead of rolling back",
			sendSecondUpdate: true,
			wantOnGenCalls:   2,
			wantGenerations:  []uint64{1, 2},
			wantSavedNumbers: []uint64{2},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			applier := &recorder{}

			var (
				onGenCalls   atomic.Int64
				savedMu      sync.Mutex
				savedNumbers []uint64
			)

			cons := flagdata.New(&flagdata.Config{
				Applier: applier,
				Now:     newFakeClock().Now,
				OnGeneration: func(gen *flagdata.Generation) {
					if onGenCalls.Add(1) == 1 {
						panic("persist panicked")
					}

					savedMu.Lock()
					defer savedMu.Unlock()

					savedNumbers = append(savedNumbers, gen.Number)
				},
			})

			events := make(chan flagsource.Event)

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			done := make(chan error, 1)

			go func() { done <- cons.Run(ctx, events) }()

			wait, stopWait := context.WithTimeout(t.Context(), 10*time.Second)
			defer stopWait()

			send := func(event flagsource.Event) {
				select {
				case events <- event:
				case <-wait.Done():
					require.Fail(t, "the consumer did not take the event")
				}
			}

			send(setEvent(setOne, setNoName, map[string]string{fileA: flagFile(1)}))
			send(pass(setOne))
			require.NoError(t, cons.Await(wait, 1))

			select {
			case <-cons.Ready():
			default:
				assert.Fail(t, "consumer should be ready even when OnGeneration panics")
			}

			if tt.sendSecondUpdate {
				send(setEvent(setOne, setNoName, map[string]string{fileA: flagFile(2)}))
			}

			send(pass(setOne))
			require.NoError(t, cons.Await(wait, 2))

			submitted := applier.all()

			gotGenerations := make([]uint64, len(submitted))
			for i, c := range submitted {
				gotGenerations[i] = c.Generation
			}

			savedMu.Lock()

			gotSaved := append([]uint64(nil), savedNumbers...)
			savedMu.Unlock()

			assert.Equal(t, tt.wantOnGenCalls, onGenCalls.Load())
			assert.Equal(t, tt.wantGenerations, gotGenerations)
			assert.Equal(t, tt.wantSavedNumbers, gotSaved)

			cancel()
			require.NoError(t, <-done)
		})
	}
}
