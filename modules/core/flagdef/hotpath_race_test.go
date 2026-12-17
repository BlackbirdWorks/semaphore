package flagdef_test

import (
	"maps"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

const (
	envEqProd = `env eq "prod"`
)

func progressiveFlag(endPercentage *float64) *flagdef.InternalFlag {
	return &flagdef.InternalFlag{
		Variations: &map[string]*any{
			"A": new(any(true)),
			"B": new(any(false)),
		},
		DefaultRule: &flagdef.Rule{
			ProgressiveRollout: &flagdef.ProgressiveRollout{
				Initial: &flagdef.ProgressiveRolloutStep{
					Variation:  new("B"),
					Percentage: new(float64(0)),
					Date:       flagspec.UTCPtr(clocktest.Instant().Add(-time.Hour)),
				},
				End: &flagdef.ProgressiveRolloutStep{
					Variation:  new("A"),
					Percentage: endPercentage,
					Date:       flagspec.UTCPtr(clocktest.Instant().Add(time.Hour)),
				},
			},
		},
	}
}

// runParallel runs fn from 8 goroutines, to be used with -race.
func runParallel(n int, fn func(i int)) {
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for i := range n {
				fn(i)
			}
		})
	}

	wg.Wait()
}

// The evaluation of a flag must never write into the flag, which is shared by all the evaluations.
func TestInternalFlag_Value_DoesNotWriteTheSharedFlag(t *testing.T) {
	t.Parallel()

	tests := []struct {
		endPercentage *float64
		// wantEndPercentage is the end percentage the flag still has after the evaluations
		wantEndPercentage *float64
		name              string
	}{
		{name: "end percentage not set", endPercentage: nil, wantEndPercentage: nil},
		{name: "end percentage 0", endPercentage: new(float64(0)), wantEndPercentage: new(float64(0))},
		{name: "end percentage above 100", endPercentage: new(float64(250)), wantEndPercentage: new(float64(250))},
		{name: "end percentage 100", endPercentage: new(float64(100)), wantEndPercentage: new(float64(100))},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			targetFlag := progressiveFlag(tt.endPercentage)

			runParallel(300, func(_ int) {
				ctx := ffcontext.NewEvaluationContext(fixtures.ContextKindUser)
				_, d := targetFlag.Value(fixtures.FlagKeyBare, ctx, flagdef.Context{Service: flagdef.NewService()})
				assert.Empty(t, d.ErrorCode)
			})
			assert.Equal(t, tt.wantEndPercentage, targetFlag.DefaultRule.ProgressiveRollout.End.Percentage,
				"the end percentage of the flag must not be modified by the evaluations")
		})
	}
}

// The evaluation context of the caller must not be modified by the enrichment: it can be shared
// by concurrent evaluations, and its custom attributes can be nil.
func TestInternalFlag_Value_DoesNotModifyTheEvaluationContext(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		ctxCustom  map[string]any
		enrichment map[string]any
		query      string
		wantMatch  bool
	}{
		{
			name:       "enrichment attribute is used by the query",
			ctxCustom:  map[string]any{fixtures.AttrPlan: fixtures.PlanFree},
			enrichment: map[string]any{fixtures.AttrEnv: fixtures.EnvProd},
			query:      envEqProd,
			wantMatch:  true,
		},
		{
			name:       "enrichment overrides the attribute of the context",
			ctxCustom:  map[string]any{fixtures.AttrEnv: "dev"},
			enrichment: map[string]any{fixtures.AttrEnv: fixtures.EnvProd},
			query:      envEqProd,
			wantMatch:  true,
		},
		{
			name:       "context attribute is kept",
			ctxCustom:  map[string]any{fixtures.AttrPlan: fixtures.PlanFree},
			enrichment: map[string]any{fixtures.AttrEnv: fixtures.EnvProd},
			query:      `plan eq "free"`,
			wantMatch:  true,
		},
		{
			name:       "nil custom attributes do not panic",
			ctxCustom:  nil,
			enrichment: map[string]any{fixtures.AttrEnv: fixtures.EnvProd},
			query:      envEqProd,
			wantMatch:  true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			targetFlag := &flagdef.InternalFlag{
				Variations: &map[string]*any{
					"A": new(any(true)),
					"B": new(any(false)),
				},
				Rules:       &[]flagdef.Rule{{Query: new(tt.query), VariationResult: new("A")}},
				DefaultRule: &flagdef.Rule{VariationResult: new("B")},
			}
			svc := flagdef.NewService()
			require.NoError(t, targetFlag.IsValid(svc))

			ctx := &customContext{key: fixtures.ContextKindUser, custom: tt.ctxCustom}

			var before map[string]any
			if tt.ctxCustom != nil {
				before = map[string]any{}
				maps.Copy(before, tt.ctxCustom)
			}

			runParallel(200, func(_ int) {
				v, _ := targetFlag.Value(
					fixtures.FlagKeyBare,
					ctx,
					flagdef.Context{EvaluationContextEnrichment: tt.enrichment, Service: svc},
				)
				assert.Equal(t, tt.wantMatch, v)
			})
			assert.Equal(t, before, ctx.custom, "the evaluation context must not be modified")
		})
	}
}

// customContext is a ffcontext.Context that exposes the map it was built with, as is.
type customContext struct {
	custom map[string]any
	key    string
}

func (c *customContext) GetKey() string            { return c.key }
func (*customContext) IsAnonymous() bool           { return false }
func (c *customContext) GetCustom() map[string]any { return c.custom }
func (c *customContext) AddCustomAttribute(n string, v any) {
	if c.custom != nil {
		c.custom[n] = v
	}
}

func (*customContext) ExtractProtectedFields() ffcontext.ContextSpecifics {
	return ffcontext.ContextSpecifics{}
}

// An update of a cache validates a new flag value that shares its rules with the flag that is published: the
// validation of rules that are resolved already must not write into them while readers copy and evaluate them.
func TestInternalFlag_IsValid_DoesNotWriteTheResolvedRulesItShares(t *testing.T) {
	t.Parallel()

	svc := flagdef.NewService()
	targetFlag := &flagdef.InternalFlag{
		Variations: &map[string]*any{
			"A": new(any(true)),
			"B": new(any(false)),
		},
		DefaultRule: &flagdef.Rule{VariationResult: new("B")},
		Rules: &[]flagdef.Rule{
			{Query: new(`plan eq "free"`), VariationResult: new("A")},
			{Query: new(`not (plan eq "pro")`), VariationResult: new("A")},
		},
	}
	require.NoError(t, targetFlag.IsValid(svc))

	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for range 200 {
				update := *targetFlag
				update.Rules = targetFlag.Rules
				assert.NoError(t, update.IsValid(svc))
			}
		})
		wg.Go(func() {
			for range 200 {
				flagCopy := targetFlag.DeepCopy()
				ctx := ffcontext.NewEvaluationContext(fixtures.ContextKindUser)
				_, d := flagCopy.Value(fixtures.FlagKeyBare, ctx, flagdef.Context{Service: svc})
				assert.Empty(t, d.ErrorCode)
			}
		})
	}

	wg.Wait()
}
