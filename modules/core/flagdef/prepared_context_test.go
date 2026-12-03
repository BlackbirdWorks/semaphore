package flagdef_test

import (
	"maps"
	"strconv"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
)

const (
	attrAnonymous    = "anonymous"
	attrKey          = "key"
	attrRegion       = "region"
	attrPlan         = "plan"
	attrTargetingKey = "targetingKey"
	ownerPerf        = "perf"
)

func TestService_PrepareContext(t *testing.T) {
	t.Parallel()

	tests := []struct {
		ctx            ffcontext.Context
		enrichment     map[string]any
		wantAttributes map[string]any
		name           string
		wantKey        string
	}{
		{
			name: "attributes and the reserved keys", ctx: attributesContext(3), wantKey: keyAlice,
			wantAttributes: map[string]any{
				attrPlan: teamPlan, "a0": "v0", attrAnonymous: false, attrKey: keyAlice, attrTargetingKey: keyAlice,
			},
		},
		{
			name: "the enrichment wins over the attribute", ctx: attributesContext(2), wantKey: keyAlice,
			enrichment: map[string]any{attrPlan: planPro, attrRegion: "eu"},
			wantAttributes: map[string]any{
				attrPlan: planPro, attrRegion: "eu", attrAnonymous: false,
				attrKey: keyAlice, attrTargetingKey: keyAlice,
			},
		},
		{
			name: "a nil context is the empty one", ctx: nil, wantKey: "",
			wantAttributes: map[string]any{attrAnonymous: false, attrKey: "", attrTargetingKey: ""},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			svc := flagdef.NewService()
			prepared := svc.PrepareContext(tt.ctx, tt.enrichment)

			assert.Equal(t, tt.wantKey, prepared.Attributes()[attrKey])
			assert.Equal(t, tt.wantAttributes, prepared.Attributes())
			// the same map for every flag of the request
			assert.Equal(t, tt.wantAttributes, prepared.Attributes())

			if tt.ctx != nil {
				assert.NotContains(t, tt.ctx.GetCustom(), attrTargetingKey, "the context of the caller is not changed")
			}

			prepared.Release()
			prepared.Release() // a second release does nothing
		})
	}
}

// One prepared context is read by many goroutines evaluating flags of every kind at the same time: with -race this
// shows that no evaluation writes the shared map, and each answer is the one of an evaluation on a context of its own.
func TestInternalFlag_Value_PreparedContextSharedByGoroutines(t *testing.T) {
	t.Parallel()

	provider := segment.NewMemoryProvider(map[string][]string{segBeta: {keyAlice}})
	metadata := map[string]any{ownerKey: ownerPerf}

	rich := onOffFlag(
		queryRule("miss", `plan eq "gold"`),
		queryRule("hit", `plan eq "team" and region eq "eu"`),
	)
	rich.Metadata = &metadata

	flags := []*flagdef.InternalFlag{
		rich,
		onOffFlag(queryRule("seg", `plan eq "team" and targetingKey in segment("beta")`)),
		onOffFlag(queryRule("json", `{"==": [{"var": "plan"}, "team"]}`)),
		onOffFlag(),
	}
	flags[3].DefaultRule = &flagdef.Rule{Percentages: &map[string]float64{variantOn: 50, variantOff: 50}}

	svc := flagdef.NewService()
	enrichment := map[string]any{attrRegion: "eu"}
	evalCtx := attributesContext(21)
	before := maps.Clone(evalCtx.GetCustom())

	for _, flag := range flags {
		require.NoError(t, flag.IsValid(svc))
	}

	prepared := svc.PrepareContext(evalCtx, enrichment)

	var wg sync.WaitGroup

	for worker := range 16 {
		wg.Go(func() {
			for round := range 50 {
				for idx, flag := range flags {
					name := "flag-" + strconv.Itoa(idx)
					alone := flagdef.Context{Service: svc, Segments: provider, EvaluationContextEnrichment: enrichment}
					shared := flagdef.Context{Service: svc, Segments: provider}

					gotValue, got := flag.Value(name, prepared, shared)
					wantValue, want := flag.Value(name, evalCtx, alone)

					assert.Equal(t, wantValue, gotValue, "worker %d round %d %s", worker, round, name)
					assert.Equal(t, want, got, "worker %d round %d %s", worker, round, name)

					// a caller that still gives the enrichment gets the same answer (merged twice, same values)
					again := shared
					again.EvaluationContextEnrichment = enrichment
					againValue, againDetails := flag.Value(name, prepared, again)

					assert.Equal(t, wantValue, againValue, "worker %d round %d %s", worker, round, name)
					assert.Equal(t, want, againDetails, "worker %d round %d %s", worker, round, name)
				}
			}
		})
	}

	wg.Wait()
	prepared.Release()

	assert.Equal(t, before, evalCtx.GetCustom(), "the evaluations do not change the context")
	assert.Equal(t, map[string]any{ownerKey: ownerPerf}, metadata, "the evaluations do not change the flag metadata")
}

// attributesContext is a context of attrs attributes: the key, a plan and attrs-2 more.
func attributesContext(attrs int) ffcontext.EvaluationContext {
	builder := ffcontext.NewEvaluationContextBuilder(keyAlice).AddCustom("plan", "team")
	for i := range attrs - 2 {
		builder.AddCustom("a"+strconv.Itoa(i), "v"+strconv.Itoa(i))
	}

	return builder.Build()
}
