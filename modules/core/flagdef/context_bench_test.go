//go:build bench

package flagdef_test

import (
	"fmt"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
)

func benchEvalContext(attrs int) ffcontext.EvaluationContext {
	builder := ffcontext.NewEvaluationContextBuilder(keyAlice).AddCustom("plan", "team")
	for i := range attrs - 2 {
		builder.AddCustom("a"+strconv.Itoa(i), "v"+strconv.Itoa(i))
	}

	return builder.Build()
}

// BenchmarkSingleEvaluationContext is the evaluation of one flag with a context of 5 or 21 attributes: a static flag,
// a flag whose second rule matches (the flag has metadata), and a flag whose rule reads a segment.
func BenchmarkSingleEvaluationContext(b *testing.B) {
	provider := segment.NewMemoryProvider(map[string][]string{segBeta: {keyAlice}})
	metadata := map[string]any{"owner": "perf", "ticket": "1"}

	static := onOffFlag()
	static.DefaultRule = &flagdef.Rule{VariationResult: new(variantOn)}

	hit := onOffFlag(queryRule("miss", `plan eq "gold"`), queryRule("hit", `plan eq "team"`))
	hit.Metadata = &metadata

	segmentRule := onOffFlag(queryRule("seg", nikunjyPlanAnd))

	flags := []struct {
		name string
		flag *flagdef.InternalFlag
		want string
	}{
		{name: "static", flag: static, want: variantOn},
		{name: "rule-hit", flag: hit, want: variantOn},
		{name: "segment-rule", flag: segmentRule, want: variantOff},
	}

	for _, attrs := range []int{5, 21} {
		for _, tt := range flags {
			b.Run(fmt.Sprintf("%s/attrs=%d", tt.name, attrs), func(b *testing.B) {
				svc := flagdef.NewService()
				require.NoError(b, tt.flag.IsValid(svc))

				evalCtx := benchEvalContext(attrs)
				flagCtx := flagdef.Context{Service: svc, Segments: provider}

				_, details := tt.flag.Value("f", evalCtx, flagCtx)
				require.Equal(b, tt.want, details.Variant)

				b.ReportAllocs()

				for b.Loop() {
					tt.flag.Value("f", evalCtx, flagCtx)
				}
			})
		}
	}
}
