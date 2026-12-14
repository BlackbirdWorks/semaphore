package flagruntime_test

import (
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
)

// A panic of the hook that tells the consumer a change was handed over does not end the loop of the engine: the
// guard logs it once, the change stays delivered and the next change reaches the consumer.
func TestEngine_PanicInTheEmitHookKeepsTheLoopRunning(t *testing.T) {
	t.Parallel()

	var calls atomic.Int32

	handler := newRecordingHandler()
	rig := newRigLogger(t, slog.New(handler), flagruntime.Hooks{OnEmit: func(flagruntime.Change) {
		if calls.Add(1) == 1 {
			panic("the emit hook panics")
		}
	}})
	rig.start()

	require.Equal(t, flagruntime.OutcomeApplied, rig.feed(content(1, simpleObjs(t, 1))).Outcome)

	first := rig.nextChange()

	require.Equal(t, flagruntime.OutcomeApplied, rig.feed(content(2, simpleObjs(t, 2))).Outcome)

	second := rig.nextChange()

	assert.Equal(t, first.FlagSet, second.FlagSet, "the next change of the set reaches the consumer")
	assert.Greater(t, second.Generation, first.Generation)
	assert.Equal(t, 1, strings.Count(handler.text(), "emit hook"), "the panic is logged once")
}
