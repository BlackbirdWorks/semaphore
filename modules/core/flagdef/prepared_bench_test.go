package flagdef_test

import (
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
)

// BenchmarkRequestContext_RuleFlags is one request that evaluates 50 flags with a rule each, with a context
// enrichment and a request of 8 attributes: the cost of the context for the whole request.
func BenchmarkRequestContext_RuleFlags(b *testing.B) {
	svc := flagdef.NewService()
	b.Cleanup(svc.Close)

	flags := make([]*flagdef.InternalFlag, 50)
	for i := range flags {
		flags[i] = &flagdef.InternalFlag{
			Variations: &map[string]*any{"on": new(any(true)), variantOff: new(any(false))},
			Rules: &[]flagdef.Rule{{
				Query:           new(`group eq "group-` + strconv.Itoa(i) + `" and plan eq "pro"`),
				VariationResult: new("on"),
			}},
			DefaultRule: &flagdef.Rule{VariationResult: new(variantOff)},
		}
		require.NoError(b, flags[i].IsValid(svc))
	}

	builder := ffcontext.NewEvaluationContextBuilder("user-1")
	for i := range 8 {
		builder.AddCustom("attr"+strconv.Itoa(i), i)
	}

	request := builder.AddCustom("group", "group-7").AddCustom("plan", "pro").Build()
	enrichment := map[string]any{envAttr: prodEnv, "region": "eu"}

	b.Run("per-flag", func(b *testing.B) {
		b.ReportAllocs()

		flagCtx := flagdef.Context{Service: svc, EvaluationContextEnrichment: enrichment}

		for b.Loop() {
			for _, flag := range flags {
				_, _ = flag.Value("flag", request, flagCtx)
			}
		}
	})

	b.Run("prepared-once", func(b *testing.B) {
		b.ReportAllocs()

		flagCtx := flagdef.Context{Service: svc}

		for b.Loop() {
			prepared := flagdef.PrepareContext(request, enrichment)

			for _, flag := range flags {
				_, _ = flag.Value("flag", prepared, flagCtx)
			}
		}
	})
}

// BenchmarkRequestContext_JSONLogicFlags evaluates 50 JsonLogic flags with the context of one request prepared once.
func BenchmarkRequestContext_JSONLogicFlags(b *testing.B) {
	svc := flagdef.NewService()
	b.Cleanup(svc.Close)

	flags := make([]*flagdef.InternalFlag, 50)
	for i := range flags {
		flags[i] = &flagdef.InternalFlag{
			Variations: &map[string]*any{"on": new(any(true)), variantOff: new(any(false))},
			Rules: &[]flagdef.Rule{{
				Query:           new(`{"and": [{"==": [{"var": "group"}, "group-` + strconv.Itoa(i) + `"]}, {"==": [{"var": "plan"}, "pro"]}]}`),
				VariationResult: new("on"),
			}},
			DefaultRule: &flagdef.Rule{VariationResult: new(variantOff)},
		}
		require.NoError(b, flags[i].IsValid(svc))
	}

	builder := ffcontext.NewEvaluationContextBuilder("user-1")
	for i := range 8 {
		builder.AddCustom("attr"+strconv.Itoa(i), i)
	}

	request := builder.AddCustom("group", "group-7").AddCustom("plan", "pro").Build()
	flagCtx := flagdef.Context{Service: svc}

	b.ReportAllocs()

	for b.Loop() {
		prepared := flagdef.PrepareContext(request, nil)

		for _, flag := range flags {
			_, _ = flag.Value("flag", prepared, flagCtx)
		}
	}
}
