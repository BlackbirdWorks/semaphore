package flagruntime_test

import (
	"log/slog"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
)

// A hook that panics on every change does not end the loop of the engine, does not spin it and does not reorder it: the
// guard logs one record per panic (with the stack, never the panic value), every change stays delivered and the later
// changes reach the consumer in order.
func TestEngine_PanicInTheEmitHookKeepsTheLoopRunning(t *testing.T) {
	t.Parallel()

	const (
		panics = 3
		marker = "secret-marker-of-the-hook"
	)

	var calls atomic.Int32

	handler := newRecordingHandler()
	rig := newRigLogger(t, slog.New(handler), flagruntime.Hooks{OnEmit: func(flagruntime.Change) {
		if calls.Add(1) <= panics {
			panic(marker)
		}
	}})
	rig.start()

	generations := make([]uint64, 0, panics+2)

	for value := 1; value <= panics+2; value++ {
		require.Equal(t, flagruntime.OutcomeApplied, rig.feed(content(uint64(value), simpleObjs(t, value))).Outcome)

		generations = append(generations, rig.nextChange().Generation)
	}

	assert.True(t, slices.IsSorted(generations), "the changes arrive in order: %v", generations)
	assert.Equal(t, panics, strings.Count(handler.text(), "emit hook"), "one record per panic")
	assert.NotContains(t, handler.text(), marker, "the value of the panic is never logged")
}
