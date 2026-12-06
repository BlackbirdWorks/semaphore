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

func (k *metadataKeeper) Expect(int) {}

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
