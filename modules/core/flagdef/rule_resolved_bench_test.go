package flagdef_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
)

// BenchmarkInternalFlagValue_MultiRuleValidated is BenchmarkInternalFlagValue_MultiRule on a flag that was validated,
// as every flag the engine serves: its rules carry their evaluator.
func BenchmarkInternalFlagValue_MultiRuleValidated(b *testing.B) {
	svc := flagdef.NewService()

	flg := newFlagWithQueries(
		`group eq "group-a" and plan eq "pro"`, `group eq "group-b" and plan eq "pro"`,
		`group eq "group-c" and plan eq "pro"`, `group eq "group-d" and plan eq "pro"`,
		`group eq "group-e" and plan eq "pro"`,
	)
	require.NoError(b, flg.IsValid(svc))

	ctx := ffcontext.NewEvaluationContextBuilder("user1").AddCustom("group", "group-e").AddCustom("plan", "pro").Build()
	flagCtx := flagdef.Context{DefaultSdkValue: false, Service: svc}

	b.ReportAllocs()
	b.ResetTimer()

	for range b.N {
		_, _ = flg.Value("multi-rule-validated", ctx, flagCtx)
	}
}

// BenchmarkInternalFlagValue_PercentageValidated evaluates a validated flag whose rule is a percentage rollout, as
// the engine serves it.
func BenchmarkInternalFlagValue_PercentageValidated(b *testing.B) {
	svc := flagdef.NewService()

	for _, tt := range []struct {
		percentages map[string]float64
		name        string
	}{
		{name: "2 variations", percentages: map[string]float64{"a": 50, "b": 50}},
		{name: "5 variations", percentages: map[string]float64{"a": 20, "b": 20, "c": 20, "d": 20, "e": 20}},
	} {
		variations := map[string]*any{
			"a": new(any("a")), "b": new(any("b")), "c": new(any("c")), "d": new(any("d")), "e": new(any("e")),
		}
		flg := &flagdef.InternalFlag{Variations: &variations, DefaultRule: &flagdef.Rule{Percentages: &tt.percentages}}
		require.NoError(b, flg.IsValid(svc))

		ctx := ffcontext.NewEvaluationContext("3f1c1a52-8a5e-4c1e-9d0a-2b7f6c2e9a10")

		b.Run(tt.name, func(b *testing.B) {
			b.ReportAllocs()

			for b.Loop() {
				_, _ = flg.Value("percentage-validated", ctx, flagdef.Context{Service: svc})
			}
		})
	}
}
