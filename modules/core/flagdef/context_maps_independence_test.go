package flagdef_test

import (
	"maps"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
)

const (
	enrichedValue = "enriched"
	sharedAttr    = "shared"
)

// The enriched view owns its merged map: the context and the enrichment of the caller stay as they were, in both
// directions.
func TestNewEnrichedContext_MapsStayIndependent(t *testing.T) {
	t.Parallel()

	base := ffcontext.NewEvaluationContextBuilder("user").AddCustom("a", 1).AddCustom(sharedAttr, "base").Build()
	enrichment := map[string]any{envAttr: prodEnv, sharedAttr: enrichedValue}

	enriched := flagdef.NewEnrichedContext(base, enrichment)

	assert.Equal(t, map[string]any{"a": 1, envAttr: prodEnv, sharedAttr: enrichedValue}, enriched.GetCustom())

	// a write through the view reaches neither the context nor the enrichment of the caller
	enriched.AddCustomAttribute("written", true)

	assert.Equal(t, map[string]any{"a": 1, sharedAttr: "base"}, base.GetCustom())
	assert.Equal(t, map[string]any{envAttr: prodEnv, sharedAttr: enrichedValue}, enrichment)

	// a write of the caller afterwards is not seen by the view
	enrichment["late"] = 1

	base.AddCustomAttribute("late", 2)

	assert.NotContains(t, enriched.GetCustom(), "late")
	assert.Equal(t, true, enriched.GetCustom()["written"])
}

// The protected fields of a snapshot are read from its map without a copy: the snapshot, the context of the caller
// and the later snapshots are not changed by the read.
func TestPreparedContext_ExtractProtectedFieldsLeavesMapsAlone(t *testing.T) {
	t.Parallel()

	base := ffcontext.NewEvaluationContextBuilder("user").AddCustom("a", 1).Build()
	prepared := flagdef.PrepareContext(base, nil)

	prepared.AddCustomAttribute(ffcontext.ReservedKey, map[string]any{"flagList": []any{"f1"}})

	before := maps.Clone(prepared.GetCustom())

	for range 3 {
		specifics := prepared.ExtractProtectedFields()
		require.Equal(t, []string{"f1"}, specifics.FlagList)
	}

	assert.Equal(t, before, prepared.GetCustom(), "the snapshot is the same after the reads")
	assert.Equal(t, map[string]any{"a": 1}, base.GetCustom(), "the context of the caller is not changed")

	// a write after the reads makes a new snapshot; the fork made before keeps its own
	forked := prepared.Fork()

	prepared.AddCustomAttribute("b", 2)

	assert.Equal(t, before, forked.GetCustom())
	assert.Contains(t, prepared.GetCustom(), "b")
	assert.Equal(t, []string{"f1"}, prepared.ExtractProtectedFields().FlagList)
}
