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
