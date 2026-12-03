//go:build bench

package flagruntime_test

import (
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagruntime"
	"github.com/blackbirdworks/semaphore/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
)

// BenchmarkDynamicSegmentsContext is the segment prefetch and the evaluation of a flag set that uses a dynamic
// segment, with a context of 5 or 21 attributes.
func BenchmarkDynamicSegmentsContext(b *testing.B) {
	source := segment.NewMemorySource(map[string][]string{audienceSegmentName: {memberAlice}})
	builder := viewBuilder(b, &memBinder{source: source})
	built, buildErr := builder.Build(b.Context(), viewContent(b, lookupDoc))
	require.NoError(b, buildErr)

	builder.Commit(built)

	set := built.Runtime.FlagSets["a"]
	eval := flagruntime.NewEvaluator(newService(b), nil)

	for _, attrs := range []int{5, 21} {
		ctxBuilder := ffcontext.NewEvaluationContextBuilder(memberAlice)
		for i := range attrs - 1 {
			ctxBuilder.AddCustom("a"+strconv.Itoa(i), "v"+strconv.Itoa(i))
		}

		evalCtx := ctxBuilder.Build()

		b.Run("audience-flag/attrs="+strconv.Itoa(attrs), func(b *testing.B) {
			res, err := eval.BoolVariationDetails(b.Context(), set, audienceFlag, evalCtx, false)
			require.NoError(b, err)
			require.True(b, res.Value)

			b.ReportAllocs()

			for b.Loop() {
				_, _ = eval.BoolVariationDetails(b.Context(), set, audienceFlag, evalCtx, false)
			}
		})

		b.Run("all-flags/attrs="+strconv.Itoa(attrs), func(b *testing.B) {
			b.ReportAllocs()

			for b.Loop() {
				_ = eval.AllFlagsState(b.Context(), set, evalCtx)
			}
		})
	}
}
