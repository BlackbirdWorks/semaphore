package flagruntime_test

import (
	"context"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
)

// tripOnce is a log handler that panics the first time it is asked about the error level after it was armed.
type tripOnce struct {
	slog.Handler

	armed *atomic.Bool
}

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

	r := newRig(t, flagruntime.Hooks{AfterSwap: func(context.Context, *flagruntime.Runtime) {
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

func (h tripOnce) Enabled(ctx context.Context, level slog.Level) bool {
	if level >= slog.LevelError && h.armed.CompareAndSwap(true, false) {
		panic("the log handler panics")
	}

	return h.Handler.Enabled(ctx, level)
}

func (h tripOnce) WithAttrs(attrs []slog.Attr) slog.Handler {
	return tripOnce{Handler: h.Handler.WithAttrs(attrs), armed: h.armed}
}

func (h tripOnce) WithGroup(name string) slog.Handler {
	return tripOnce{Handler: h.Handler.WithGroup(name), armed: h.armed}
}

// A panic of the log of the admin key collisions, which runs after the store, does not undo the round: the new runtime
// serves, the guard logs the panic, and the next content is applied.
func TestEngine_PanicInTheCollisionLogLeavesTheRoundApplied(t *testing.T) {
	t.Parallel()

	secret := testsecret.Decode("QURNSU4tU0VDUkVULTk=")

	armed := &atomic.Bool{}
	handler := newRecordingHandler()
	rig := newRigLogger(t, slog.New(tripOnce{Handler: handler, armed: armed}), flagruntime.Hooks{})
	rig.start()

	rig.reload(bootstrapFromYAML(t, "version: 2\nauth:\n  adminKeys: ["+secret+"]\n"))

	feed := func(gen int, keys ...string) flagruntime.RoundResult {
		sets := []flagspec.FlagSet{fset("a", src("f1"), keys...)}

		return rig.feed(content(uint64(gen), objs{"f1": flagsObj(gen, "x"), setsName: setsObj(t, sets...)}))
	}

	armed.Store(true)

	res := feed(1, secret, keyA)
	assert.Equal(t, flagruntime.OutcomeApplied, res.Outcome, res.Detail)

	current := rig.holder.Load()
	assert.EqualValues(t, 1, current.Generation)
	assert.Equal(t, 1, current.Status.DisabledAdminKeys)

	_, routed := routedSet(current, keyA)
	assert.True(t, routed, "the other key of the flag set is routed")

	assert.Contains(t, handler.text(), "panic recovered in background work")
	assert.Equal(t, 1, strings.Count(handler.text(), "log the admin key collisions"))
	assert.NotContains(t, handler.text(), secret)

	res = feed(2, keyA)
	assert.Equal(t, flagruntime.OutcomeApplied, res.Outcome, res.Detail)
	assert.EqualValues(t, 2, rig.holder.Load().Generation)
}
