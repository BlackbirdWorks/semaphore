package flagdef_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

// the currentDateTime set by the evaluation context enrichment is the date of the evaluation for
// the scheduled steps and the experimentation, as it is when the caller sets it in its context.
func TestInternalFlag_Value_EnrichedCurrentDateTime(t *testing.T) {
	t.Parallel()

	now := clocktest.Instant()
	enrichmentAt := func(d time.Time) map[string]any {
		return map[string]any{
			fixtures.GoFeatureFlagOrg: map[string]any{fixtures.CurrentDateTime: d.Format(time.RFC3339Nano)},
		}
	}
	scheduled := func() *flagdef.InternalFlag {
		return &flagdef.InternalFlag{
			Variations:  &map[string]*any{"A": new(any("a")), "B": new(any("b"))},
			DefaultRule: &flagdef.Rule{VariationResult: new("A")},
			Scheduled: &[]flagdef.ScheduledStep{{
				Date:        new(now.Add(24 * time.Hour)),
				DefaultRule: &flagdef.Rule{VariationResult: new("B")},
			}},
		}
	}
	experimentation := func() *flagdef.InternalFlag {
		return &flagdef.InternalFlag{
			Variations:      &map[string]*any{"A": new(any("a"))},
			DefaultRule:     &flagdef.Rule{VariationResult: new("A")},
			Experimentation: &flagdef.ExperimentationRollout{End: new(now.Add(24 * time.Hour))},
		}
	}

	tests := []struct {
		name        string
		flag        *flagdef.InternalFlag
		enrichment  map[string]any
		callerDate  *time.Time
		wantVariant string
	}{
		{
			name: "scheduled step due at the enriched date", flag: scheduled(),
			enrichment: enrichmentAt(now.Add(7 * 24 * time.Hour)), wantVariant: "B",
		},
		{
			name: "scheduled step not due at the enriched date", flag: scheduled(),
			enrichment:  enrichmentAt(now.Add(-time.Hour)),
			callerDate:  new(now.Add(7 * 24 * time.Hour)),
			wantVariant: "A",
		},
		{
			name: "experimentation over at the enriched date", flag: experimentation(),
			enrichment: enrichmentAt(now.Add(7 * 24 * time.Hour)), wantVariant: flagdef.VariationSDKDefault,
		},
		{
			name: "experimentation running at the enriched date", flag: experimentation(),
			enrichment:  enrichmentAt(now),
			callerDate:  new(now.Add(7 * 24 * time.Hour)),
			wantVariant: "A",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx := ffcontext.NewEvaluationContextBuilder(fixtures.ContextKindUser).Build()
			if tt.callerDate != nil {
				ctx.AddCustomAttribute(fixtures.GoFeatureFlagOrg, map[string]any{
					fixtures.CurrentDateTime: tt.callerDate.Format(time.RFC3339Nano),
				})
			}

			_, d := tt.flag.Value(
				fixtures.FlagKeyBare,
				ctx,
				flagdef.Context{Service: flagdef.NewService(), EvaluationContextEnrichment: tt.enrichment},
			)
			assert.Equal(t, tt.wantVariant, d.Variant)
			// the context of the caller is not modified
			if tt.callerDate == nil {
				assert.NotContains(t, ctx.GetCustom(), fixtures.GoFeatureFlagOrg)
			}
		})
	}
}
