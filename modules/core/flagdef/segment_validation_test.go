package flagdef_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
)

const (
	lateSegment = "late"
	// rulesLateQuery is a Rules query that targets the segment "late", jsonLogicLateQuery the same in JsonLogic.
	rulesLateQuery     = `targetingKey in segment("late")`
	jsonLogicLateQuery = `{"inSegment": [{"var": "targetingKey"}, "late"]}`
	// escapedLateQuery writes the operator with a JSON escape: it has no literal marker of the operation.
	escapedLateQuery = `{"\u0069nSegment": [{"var": "targetingKey"}, "late"]}`
)

// A validated flag evaluates the segment queries of its rules and of its scheduled steps, whatever the format of the
// query and the way it is written: the step is only due from its date.
func TestInternalFlag_Value_SegmentQueriesOfAValidatedFlag(t *testing.T) {
	t.Parallel()

	base := clocktest.Instant()

	tests := []struct {
		name        string
		query       string
		wantVariant string
		wantNames   []string
		offset      time.Duration
		inStep      bool
	}{
		{name: "rules query of a rule", query: rulesLateQuery, wantVariant: "on", wantNames: []string{lateSegment}},
		{
			name:        "jsonlogic query of a rule",
			query:       jsonLogicLateQuery,
			wantVariant: "on",
			wantNames:   []string{lateSegment},
		},
		{
			name:        "jsonlogic query with an escaped operator",
			query:       escapedLateQuery,
			wantVariant: "on",
			wantNames:   []string{lateSegment},
		},
		{
			name: "rules query of a step that is due", query: rulesLateQuery, inStep: true, offset: time.Hour,
			wantVariant: "on", wantNames: []string{lateSegment},
		},
		{
			name: "rules query of a step that is not due yet", query: rulesLateQuery, inStep: true, offset: -time.Hour,
			wantVariant: variantOff, wantNames: []string{lateSegment},
		},
		{
			name: "jsonlogic query of a step that is due", query: jsonLogicLateQuery, inStep: true, offset: time.Hour,
			wantVariant: "on", wantNames: []string{lateSegment},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			svc := flagdef.NewService()
			flg := onOffFlag(queryRule("r0", `age gt 1`))

			if tt.inStep {
				patch := flagdef.InternalFlag{Rules: &[]flagdef.Rule{{Name: new("r0"), Query: new(tt.query)}}}
				flg.Scheduled = &[]flagdef.ScheduledStep{{Date: new(base), InternalFlag: patch}}
			} else {
				(*flg.Rules)[0].Query = new(tt.query)
			}

			require.NoError(t, flg.IsValid(svc))
			assert.Equal(t, tt.wantNames, flg.SegmentNames(svc))
			assert.True(t, flg.UsesSegments(svc))

			provider := segment.NewMemoryProvider(map[string][]string{lateSegment: {"k"}})

			// the same evaluation twice: the second one reads what the first one left in the Service
			for range 2 {
				_, details := flg.Value(
					"f",
					atDate(ffcontext.NewEvaluationContext("k"), base.Add(tt.offset)),
					flagdef.Context{Service: svc, Segments: provider},
				)
				assert.Equal(t, tt.wantVariant, details.Variant)

				if tt.wantVariant == "on" {
					assert.Equal(t, segment.StatusHealthy, details.SegmentStatus)
				}
			}
		})
	}
}
