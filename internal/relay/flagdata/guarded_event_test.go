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

// A panic while one source event is handled (here the applier that the pass hands its content to) drops that event
// only: Run goes on with the next one, the caller that waits for the pass is released, and the next pass is applied.
func TestConsumer_Run_AnEventThatPanicsIsDropped(t *testing.T) {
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

	// A plain pass without another KindSet event retries submitting the unapplied content from the rolled-back pass.
	send(pass(setOne))
	require.NoError(t, cons.Await(wait, 2))

	send(setEvent(setOne, setNoName, map[string]string{fileA: flagFile(2)}))
	send(pass(setOne))
	require.NoError(t, cons.Await(wait, 3))

	assert.Equal(t, int64(3), applier.calls.Load())
	assert.Len(t, applier.all(), 2, "both the retried pass and the next update were applied")

	cancel()
	require.NoError(t, <-done)
}
