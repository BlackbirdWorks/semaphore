package flagruntime_test

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagruntime"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/modules/core/model"
)

// allocsOf runs a function many times and returns the allocations of one run and what the last run returned: the
// result is compared by the caller after the measurement, so the compiler cannot drop the work.
func allocsOf(run func() any) (float64, any) {
	var sink any

	allocs := testing.AllocsPerRun(200, func() { sink = run() })

	return allocs, sink
}

func found(set *flagruntime.FlagSet, key string) bool {
	_, ok := set.Flag(key)

	return ok
}

// Looking up a flag of a flag set never allocates: for a flag that is there, for one that is not, and on a nil flag
// set.
// The last row is the control: it allocates on purpose, and the harness must see it.
//
//nolint:paralleltest // AllocsPerRun counts allocations from concurrent tests across the process
func TestFlagSet_FlagAllocations_AllocationsBudget(t *testing.T) {
	set := &flagruntime.FlagSet{
		Name: "named", Flags: map[string]*flagdef.InternalFlag{"f": {Metadata: &map[string]any{"k": 1}}},
	}
	none := (*flagruntime.FlagSet)(nil)

	tests := []struct {
		run        func() any
		want       any
		name       string
		wantAllocs float64
		control    bool
	}{
		{name: "a flag that is there", want: true, run: func() any { return found(set, "f") }},
		{name: "a flag that is not there", want: false, run: func() any { return found(set, "g") }},
		{name: "a nil flag set", want: false, run: func() any { return found(none, "f") }},
		{
			name:    "control: a function that allocates",
			want:    "1 2",
			control: true,
			run:     func() any { return fmt.Sprint(1, 2) },
		},
	}

	for _, tt := range tests {
		allocs, got := allocsOf(tt.run)

		if tt.control {
			assert.Positive(t, allocs, "%s: the harness sees an allocation", tt.name)
		} else {
			assert.InDelta(t, tt.wantAllocs, allocs, 0, tt.name)
		}

		assert.Equal(t, tt.want, got, tt.name)
	}
}

// The response metadata of a result that has a map costs nothing: the keys are added to the map of the caller, and a
// result that is not cacheable is returned as it is. The frames of an evaluation without a tracking hook, with and
// without enrichment, are measured against the engine in TestEvaluator_AllocationsEqualTheEngine_AllocationsBudget and
// TestEvaluator_TrackedAllocations_AllocationsBudget.
//
//nolint:paralleltest // AllocsPerRun counts allocations from concurrent tests across the process
func TestEvaluator_ResponseMetadataAllocations_AllocationsBudget(t *testing.T) {
	eval := flagruntime.NewEvaluator(nil, nil)
	cacheable := model.RawVarResult{Cacheable: true, Metadata: map[string]any{}}
	notCacheable := model.RawVarResult{Metadata: map[string]any{"a": 1}}

	tests := []struct {
		res  *model.RawVarResult
		want map[string]any
		name string
	}{
		{
			name: "cacheable, with a map",
			res:  &cacheable,
			want: map[string]any{flagruntime.LegacyMetadataCacheable: true, flagruntime.MetadataCacheable: true},
		},
		{name: "not cacheable", res: &notCacheable, want: map[string]any{"a": 1}},
	}

	for _, tt := range tests {
		allocs, got := allocsOf(func() any { return eval.ResponseMetadata(tt.res) })

		assert.InDelta(t, 0, allocs, 0, tt.name)
		assert.Equal(t, tt.want, got, tt.name)
	}
}
