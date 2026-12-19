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

func partialRolloutStep(variation string, percentage float64, at time.Time) *flagdef.ProgressiveRolloutStep {
	return &flagdef.ProgressiveRolloutStep{
		Variation:  &variation,
		Percentage: &percentage,
		Date:       flagspec.UTCPtr(at),
	}
}

func TestRule_MergeRules_PartialProgressiveRollout(t *testing.T) {
	t.Parallel()

	past := time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)
	future := past.Add(24 * time.Hour)

	initial := partialRolloutStep("a", 0, past)
	end := partialRolloutStep("b", 100, future)

	tests := []struct {
		base        *flagdef.ProgressiveRollout
		update      *flagdef.ProgressiveRollout
		name        string
		wantInitial bool
		wantEnd     bool
	}{
		{
			name:        "base has only initial, update adds end",
			base:        &flagdef.ProgressiveRollout{Initial: initial},
			update:      &flagdef.ProgressiveRollout{End: end},
			wantInitial: true,
			wantEnd:     true,
		},
		{
			name:        "base has only end, update adds initial",
			base:        &flagdef.ProgressiveRollout{End: end},
			update:      &flagdef.ProgressiveRollout{Initial: initial},
			wantInitial: true,
			wantEnd:     true,
		},
		{
			name:        "base has only end, update adds end",
			base:        &flagdef.ProgressiveRollout{End: end},
			update:      &flagdef.ProgressiveRollout{End: end},
			wantInitial: false,
			wantEnd:     true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rule := flagdef.Rule{ProgressiveRollout: tt.base}
			baseInitial, baseEnd := tt.base.Initial, tt.base.End

			require.NotPanics(t, func() {
				rule.MergeRules(flagdef.Rule{ProgressiveRollout: tt.update})
			})

			require.NotNil(t, rule.ProgressiveRollout)
			assert.Equal(t, tt.wantInitial, rule.ProgressiveRollout.Initial != nil && rule.ProgressiveRollout.Initial.Variation != nil)
			assert.Equal(t, tt.wantEnd, rule.ProgressiveRollout.End != nil && rule.ProgressiveRollout.End.Variation != nil)

			// the steps of the base are never edited in place
			assert.Same(t, baseInitial, tt.base.Initial)
			assert.Same(t, baseEnd, tt.base.End)
		})
	}
}

func TestInternalFlag_Value_ScheduledPartialRollout(t *testing.T) {
	t.Parallel()

	past := time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)

	tests := []struct {
		rules     *[]flagdef.Rule
		name      string
		scheduled []flagdef.ScheduledStep
	}{
		{
			name: "disabled targeting rule with initial only, step enables it and brings end",
			rules: &[]flagdef.Rule{{
				Name:               new("r"),
				Query:              new(keyEqAbc),
				Disable:            new(true),
				ProgressiveRollout: &flagdef.ProgressiveRollout{Initial: partialRolloutStep("off", 0, past)},
			}},
			scheduled: []flagdef.ScheduledStep{{
				Date: flagspec.UTCPtr(past),
				InternalFlag: flagdef.InternalFlag{Rules: &[]flagdef.Rule{{
					Name:               new("r"),
					Disable:            new(false),
					ProgressiveRollout: &flagdef.ProgressiveRollout{End: partialRolloutStep("on", 100, past.Add(time.Hour))},
				}}},
			}},
		},
		{
			name: "two steps, the first sets end only and the second initial",
			scheduled: []flagdef.ScheduledStep{
				{
					Date: flagspec.UTCPtr(past),
					InternalFlag: flagdef.InternalFlag{DefaultRule: &flagdef.Rule{
						ProgressiveRollout: &flagdef.ProgressiveRollout{End: partialRolloutStep("on", 100, past.Add(time.Hour))},
					}},
				},
				{
					Date: flagspec.UTCPtr(past.Add(time.Minute)),
					InternalFlag: flagdef.InternalFlag{DefaultRule: &flagdef.Rule{
						ProgressiveRollout: &flagdef.ProgressiveRollout{Initial: partialRolloutStep("off", 0, past)},
					}},
				},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			svc := flagdef.NewService()
			flg := &flagdef.InternalFlag{
				Variations:  &map[string]*any{"on": new(any(true)), "off": new(any(false))},
				Rules:       tt.rules,
				DefaultRule: &flagdef.Rule{VariationResult: new("on")},
				Scheduled:   &tt.scheduled,
			}

			require.NoError(t, flg.IsValid(svc))

			ctx := atFixedNow(ffcontext.NewEvaluationContext("abc"))
			flagCtx := flagdef.Context{Service: svc}

			require.NotPanics(t, func() {
				for range 2 {
					flg.Value("flag", ctx, flagCtx)
				}
			})
		})
	}
}

func TestInternalFlag_Value_ScheduledTrackEventsAndVersion(t *testing.T) {
	t.Parallel()

	past := time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)
	future := time.Date(2100, 1, 1, 0, 0, 0, 0, time.UTC)

	tests := []struct {
		name            string
		stepAt          time.Time
		wantVersion     string
		wantTrackEvents bool
		stepTrackEvents bool
	}{
		{name: "due step turns trackEvents off and sets the version", stepAt: past, stepTrackEvents: false, wantTrackEvents: false, wantVersion: "v2"},
		{name: "step not due keeps the base values", stepAt: future, stepTrackEvents: false, wantTrackEvents: true, wantVersion: "v1"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			svc := flagdef.NewService()
			flg := &flagdef.InternalFlag{
				Variations:  &map[string]*any{"on": new(any(true))},
				DefaultRule: &flagdef.Rule{VariationResult: new("on")},
				Version:     new("v1"),
				TrackEvents: new(true),
				Scheduled: &[]flagdef.ScheduledStep{{
					Date: flagspec.UTCPtr(tt.stepAt),
					InternalFlag: flagdef.InternalFlag{
						TrackEvents: new(tt.stepTrackEvents),
						Version:     new("v2"),
					},
				}},
			}
			require.NoError(t, flg.IsValid(svc))

			_, details := flg.Value("flag", atFixedNow(ffcontext.NewEvaluationContext("user")), flagdef.Context{Service: svc})

			assert.Equal(t, tt.wantTrackEvents, details.EffectiveTrackEvents(flg.IsTrackEvents()))
			assert.Equal(t, tt.wantVersion, details.EffectiveVersion(flg.GetVersion()))
		})
	}
}

func TestResolutionDetails_Effective(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name            string
		details         flagdef.ResolutionDetails
		wantTrackEvents bool
		wantVersion     string
	}{
		{name: "zero value falls back to the flag", details: flagdef.ResolutionDetails{}, wantTrackEvents: true, wantVersion: "flag"},
		{
			name:            "set values win",
			details:         flagdef.ResolutionDetails{TrackEventsSet: true, VersionSet: true, Version: "step"},
			wantTrackEvents: false,
			wantVersion:     "step",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.wantTrackEvents, tt.details.EffectiveTrackEvents(true))
			assert.Equal(t, tt.wantVersion, tt.details.EffectiveVersion("flag"))
		})
	}
}
