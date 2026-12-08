package flagdata_test

import (
	"context"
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
