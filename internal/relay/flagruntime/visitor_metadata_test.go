package flagruntime_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/flagstate"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
)

const visitorFlagsYAML = `
own-meta:
  variations: {on: true, off: false}
  metadata: {team: core, tier: gold}
  defaultRule: {name: default, variation: on}
no-meta:
  variations: {on: true, off: false}
  defaultRule: {name: default, variation: on}
`

// metadataKeeper keeps the metadata map of each state, as the bulk answer does: the map is read-only and outlives the
// call.
type metadataKeeper struct {
	maps map[string]map[string]any
}

// keyLister keeps the keys that a visit received, in order.
type keyLister struct{ keys []string }

func (*metadataKeeper) Expect(int) {}

func (k *metadataKeeper) Visit(key string, state *flagstate.FlagState) {
	if k.maps == nil {
		k.maps = map[string]map[string]any{}
	}

	k.maps[key] = state.Metadata
}

// The metadata map that a visit receives is the one that every answer of the flag shares: a visitor reads it and keeps
// it, never changes it (see StateVisitor). Two passes over the same flags, the maps of the first kept, give the same
// metadata, and the metadata of the flag is the one its definition names.
func TestEachFlagState_MetadataIsTheDefinitionsOnEveryPass(t *testing.T) {
	t.Parallel()

	set := runtimeOf(t, []byte(visitorFlagsYAML), flagspec.FormatYAML)
	eval := flagruntime.NewEvaluator(newService(t), nil)
	evalCtx := ffcontext.NewEvaluationContextBuilder("user-1").Build()

	var first, second metadataKeeper

	eval.EachFlagState(t.Context(), set, evalCtx, nil, &first)
	eval.EachFlagState(t.Context(), set, evalCtx, nil, &second)

	require.Contains(t, first.maps, "own-meta")
	assert.Equal(t, "core", second.maps["own-meta"]["team"])
	assert.Equal(t, "gold", second.maps["own-meta"]["tier"])
	assert.Equal(t, first.maps["own-meta"], second.maps["own-meta"], "the second pass sees the first one's metadata")

	table := eval.GetFlagStates(t.Context(), set, evalCtx, nil)
	assert.Equal(t, "core", table.GetFlags()["own-meta"].Metadata["team"],
		"the table of the states sees the definition's metadata")
}

func (*keyLister) Expect(int) {}

func (l *keyLister) Visit(key string, _ *flagstate.FlagState) { l.keys = append(l.keys, key) }

// Each flag set orders its own flags: a flag set built after an added, a removed and a renamed flag lists exactly its
// own flags in key order, and the first one still lists its own on every pass.
func TestEachFlagState_EachFlagSetKeepsItsOwnOrder(t *testing.T) {
	t.Parallel()

	const (
		before = "b-flag:\n  variations: {on: true}\n  defaultRule: {variation: on}\n" +
			"d-flag:\n  variations: {on: true}\n  defaultRule: {variation: on}\n"
		after = "a-flag:\n  variations: {on: true}\n  defaultRule: {variation: on}\n" +
			"c-flag:\n  variations: {on: true}\n  defaultRule: {variation: on}\n" +
			"d-flag:\n  variations: {on: true}\n  defaultRule: {variation: on}\n"
	)

	eval := flagruntime.NewEvaluator(newService(t), nil)
	evalCtx := ffcontext.NewEvaluationContextBuilder("user-1").Build()
	older := runtimeOf(t, []byte(before), flagspec.FormatYAML)
	newer := runtimeOf(t, []byte(after), flagspec.FormatYAML)

	for range 2 {
		var oldList, newList keyLister

		eval.EachFlagState(t.Context(), older, evalCtx, nil, &oldList)
		eval.EachFlagState(t.Context(), newer, evalCtx, nil, &newList)

		assert.Equal(t, []string{"b-flag", "d-flag"}, oldList.keys)
		assert.Equal(t, []string{"a-flag", "c-flag", "d-flag"}, newList.keys)
	}
}
