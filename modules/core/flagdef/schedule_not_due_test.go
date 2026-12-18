package flagdef_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
)

func TestInternalFlag_ScheduledStepsNotDue(t *testing.T) {
	t.Parallel()

	now := fixedNow()

	tests := []struct {
		stepAt   time.Time
		name     string
		wantSame bool
		wantBase bool
	}{
		{name: "step in the future is the flag itself", stepAt: now.Add(time.Hour), wantSame: true, wantBase: true},
		{name: "step due now is a copy", stepAt: now, wantSame: false, wantBase: false},
		{name: "step in the past is a copy", stepAt: now.Add(-time.Hour), wantSame: false, wantBase: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			svc := flagdef.NewService()
			flg := &flagdef.InternalFlag{
				Variations: &map[string]*any{
					"before-step": new(any(map[string]any{"k": []any{1}})),
					"after-step":  new(any(map[string]any{"k": []any{2}})),
				},
				DefaultRule: &flagdef.Rule{VariationResult: new("before-step")},
				Scheduled: &[]flagdef.ScheduledStep{{
					Date:        flagspec.UTCPtr(tt.stepAt),
					DefaultRule: &flagdef.Rule{VariationResult: new("after-step")},
				}},
			}
			require.NoError(t, flg.IsValid(svc))

			effective, err := flg.EffectiveAt(svc, now)
			require.NoError(t, err)
			assert.Equal(t, tt.wantSame, effective == flg)

			ctx := atFixedNow(ffcontext.NewEvaluationContext("user"))
			flagCtx := flagdef.Context{Service: svc}

			// the value belongs to the caller: writing into it changes nothing for the next evaluation
			for range 2 {
				value, details := flg.Value("flag", ctx, flagCtx)
				assert.Equal(t, tt.wantBase, details.Variant == "before-step")

				object, _ := value.(map[string]any)
				require.NotNil(t, object)

				list, _ := object["k"].([]any)
				require.Len(t, list, 1)
				list[0] = "mutated"
				object["added"] = true
			}
		})
	}
}

// scheduledNotDueFlag is a flag with a step in the future, whose metadata, variations and rule hold maps and lists.
func scheduledNotDueFlag(t *testing.T, svc *flagdef.Service) *flagdef.InternalFlag {
	t.Helper()

	flg := &flagdef.InternalFlag{
		Metadata: &map[string]any{
			"owner": "team",
			"tags":  []any{"a", "b"},
			"links": map[string]any{"doc": []any{"x"}},
		},
		Variations: &map[string]*any{
			"before-step": new(any(map[string]any{"k": []any{1}})),
			"after-step":  new(any(map[string]any{"k": []any{2}})),
		},
		Rules: &[]flagdef.Rule{{
			Name:            new("rule-one"),
			Query:           new(`key eq "user"`),
			VariationResult: new("before-step"),
		}},
		DefaultRule: &flagdef.Rule{VariationResult: new("before-step")},
		Scheduled: &[]flagdef.ScheduledStep{{
			Date:        flagspec.UTCPtr(fixedNow().Add(time.Hour)),
			DefaultRule: &flagdef.Rule{VariationResult: new("after-step")},
		}},
	}
	require.NoError(t, flg.IsValid(svc))

	return flg
}

// TestInternalFlag_ScheduledStepsNotDueIsNotCorruptedByTheCaller changes everything that a caller reaches in the answer
// of a flag with a step that is not due, then evaluates again: the answer is what a flag that was never evaluated gives.
func TestInternalFlag_ScheduledStepsNotDueIsNotCorruptedByTheCaller(t *testing.T) {
	t.Parallel()

	svc := flagdef.NewService()
	flg := scheduledNotDueFlag(t, svc)
	ctx := atFixedNow(ffcontext.NewEvaluationContext("user"))
	flagCtx := flagdef.Context{Service: svc}

	for range 3 {
		value, details := flg.Value("flag", ctx, flagCtx)

		object, _ := value.(map[string]any)
		require.NotNil(t, object)

		list, _ := object["k"].([]any)
		require.Len(t, list, 1)
		list[0] = "mutated"
		object["added"] = true

		require.NotNil(t, details.RuleName)
		*details.RuleName = "mutated"

		owned := details.OwnedMetadata()
		owned["owner"] = "mutated"
		owned["added"] = true

		tags, _ := owned["tags"].([]any)
		require.Len(t, tags, 2)
		tags[0] = "mutated"

		links, _ := owned["links"].(map[string]any)
		require.NotNil(t, links)

		doc, _ := links["doc"].([]any)
		require.Len(t, doc, 1)
		doc[0] = "mutated"
		links["added"] = true
	}

	freshSvc := flagdef.NewService()
	fresh := scheduledNotDueFlag(t, freshSvc)

	gotValue, gotDetails := flg.Value("flag", ctx, flagCtx)
	wantValue, wantDetails := fresh.Value("flag", ctx, flagdef.Context{Service: freshSvc})

	assert.Equal(t, wantValue, gotValue)
	assert.Equal(t, wantDetails.RuleName, gotDetails.RuleName)
	assert.Equal(t, wantDetails.OwnedMetadata(), gotDetails.OwnedMetadata())
	assert.Equal(t, fresh.Metadata, flg.Metadata)
	assert.Equal(t, fresh.Variations, flg.Variations)
	assert.Equal(t, "rule-one", *(*flg.Rules)[0].Name)
	assert.Equal(t, *(*fresh.Rules)[0].Query, *(*flg.Rules)[0].Query)
	assert.Equal(t, *fresh.DefaultRule.VariationResult, *flg.DefaultRule.VariationResult)
}
