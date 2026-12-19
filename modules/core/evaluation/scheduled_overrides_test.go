package evaluation_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/modules/core/evaluation"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
)

func TestEvaluate_ScheduledTrackEventsAndVersion(t *testing.T) {
	t.Parallel()

	past := time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)
	future := time.Date(2100, 1, 1, 0, 0, 0, 0, time.UTC)

	tests := []struct {
		name            string
		stepAt          time.Time
		wantVersion     string
		wantTrackEvents bool
	}{
		{name: "due step overrides both", stepAt: past, wantTrackEvents: false, wantVersion: "v2"},
		{name: "step not due keeps the base", stepAt: future, wantTrackEvents: true, wantVersion: "v1"},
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
					Date:         flagspec.UTCPtr(tt.stepAt),
					InternalFlag: flagdef.InternalFlag{TrackEvents: new(false), Version: new("v2")},
				}},
			}
			require.NoError(t, flg.IsValid(svc))

			result, err := evaluation.Evaluate(flg, "flag", ffcontext.NewEvaluationContext("user"),
				flagdef.Context{Service: svc}, false)
			require.NoError(t, err)

			assert.Equal(t, tt.wantTrackEvents, result.TrackEvents)
			assert.Equal(t, tt.wantVersion, result.Version)
		})
	}
}
