package flagruntime_test

import (
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
)

// A panic while a content is built, or while the candidate is swapped in, drops that content: the runtime that serves
// stays and the decision says rejected; the next valid content is applied.
func TestEngine_PanicWhileBuildingKeepsServingAndTakesTheNextContent(t *testing.T) {
	t.Parallel()

	tests := []struct {
		hooks func(boom *atomic.Bool) flagruntime.Hooks
		name  string
	}{
		{
			name: "the build panics",
			hooks: func(boom *atomic.Bool) flagruntime.Hooks {
				return flagruntime.Hooks{OnParse: func(flagruntime.ParseEvent) {
					if boom.Load() {
						panic("the parser panics on this content")
					}
				}}
			},
		},
		{
			name: "the swap panics",
			hooks: func(boom *atomic.Bool) flagruntime.Hooks {
				return flagruntime.Hooks{BeforeSwap: func(*flagruntime.Runtime) error {
					if boom.Load() {
						panic("the hook panics on this candidate")
					}

					return nil
				}}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var boom atomic.Bool

			r := newRig(t, tt.hooks(&boom))
			r.start()

			require.Equal(t, flagruntime.OutcomeApplied, r.feed(content(1, simpleObjs(t, 1))).Outcome)

			boom.Store(true)

			res := r.feed(content(2, simpleObjs(t, 2)))
			assert.Equal(t, flagruntime.OutcomeRejected, res.Outcome)

			set, ok := routedSet(r.holder.Load(), keyA)
			require.True(t, ok)
			assert.EqualValues(t, 1, value(set, "x"), "the previous value keeps serving")

			boom.Store(false)

			res = r.feed(content(3, simpleObjs(t, 3)))
			assert.Equal(t, flagruntime.OutcomeApplied, res.Outcome)

			set, ok = routedSet(r.holder.Load(), keyA)
			require.True(t, ok)
			assert.EqualValues(t, 3, value(set, "x"))
		})
	}
}

// A panic of the hook that runs after the store does not undo the round: the new runtime serves and the round is
// reported as applied; the next content is applied on top of it.
func TestEngine_PanicAfterTheStoreLeavesTheRoundApplied(t *testing.T) {
	t.Parallel()

	var boom atomic.Bool

	r := newRig(t, flagruntime.Hooks{AfterSwap: func(*flagruntime.Runtime) {
		if boom.Load() {
			panic("the hook panics after the store")
		}
	}})
	r.start()

	require.Equal(t, flagruntime.OutcomeApplied, r.feed(content(1, simpleObjs(t, 1))).Outcome)

	boom.Store(true)

	res := r.feed(content(2, simpleObjs(t, 2)))
	assert.Equal(t, flagruntime.OutcomeApplied, res.Outcome)

	set, ok := routedSet(r.holder.Load(), keyA)
	require.True(t, ok)
	assert.EqualValues(t, 2, value(set, "x"), "the new value serves")

	boom.Store(false)

	res = r.feed(content(3, simpleObjs(t, 3)))
	assert.Equal(t, flagruntime.OutcomeApplied, res.Outcome)

	set, ok = routedSet(r.holder.Load(), keyA)
	require.True(t, ok)
	assert.EqualValues(t, 3, value(set, "x"))
}
