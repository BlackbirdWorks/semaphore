package flagdef_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/pkgs/spanattr"
)

// ChangedBetween says whether a flag is served differently at two dates, and CrossesBoundary whether a date of the flag
// lies between them.
func TestInternalFlag_ChangedBetween(t *testing.T) {
	t.Parallel()

	noon := time.Date(2030, time.January, 1, 12, 0, 0, 0, time.UTC)
	before, after := noon.Add(-time.Hour), noon.Add(time.Hour)
	step := func(variation string) flagdef.ScheduledStep {
		return flagdef.ScheduledStep{
			Date:        flagspec.UTCPtr(noon),
			DefaultRule: &flagdef.Rule{VariationResult: &variation},
		}
	}

	tests := []struct {
		build        func(flg *flagdef.InternalFlag)
		from         time.Time
		to           time.Time
		name         string
		wantDated    bool
		wantCrossing bool
		wantChanged  bool
	}{
		{name: "a flag with no date", from: before, to: after, build: func(*flagdef.InternalFlag) {}},
		{
			name: "a step that changes the flag", from: before, to: after, wantDated: true, wantCrossing: true,
			wantChanged: true, build: func(flg *flagdef.InternalFlag) {
				flg.Scheduled = &[]flagdef.ScheduledStep{step("B")}
			},
		},
		{
			name: "a step that sets what the flag already is", from: before, to: after, wantDated: true,
			wantCrossing: true, build: func(flg *flagdef.InternalFlag) {
				flg.Scheduled = &[]flagdef.ScheduledStep{step("A")}
			},
		},
		{
			name: "both dates before the step", from: before.Add(-time.Hour), to: before, wantDated: true,
			build: func(flg *flagdef.InternalFlag) { flg.Scheduled = &[]flagdef.ScheduledStep{step("B")} },
		},
		{
			name: "both dates after the step", from: after, to: after.Add(time.Hour), wantDated: true,
			build: func(flg *flagdef.InternalFlag) { flg.Scheduled = &[]flagdef.ScheduledStep{step("B")} },
		},
		{
			name: "the step date is the end of the interval", from: before, to: noon, wantDated: true,
			wantCrossing: true, wantChanged: true,
			build: func(flg *flagdef.InternalFlag) { flg.Scheduled = &[]flagdef.ScheduledStep{step("B")} },
		},
		{
			name: "the step date is the start of the interval", from: noon, to: after, wantDated: true,
			wantCrossing: true,
			build:        func(flg *flagdef.InternalFlag) { flg.Scheduled = &[]flagdef.ScheduledStep{step("B")} },
		},
		{
			name: "the experimentation window opens", from: before, to: after, wantDated: true, wantCrossing: true,
			wantChanged: true, build: func(flg *flagdef.InternalFlag) {
				flg.Experimentation = &flagdef.ExperimentationRollout{Start: flagspec.UTCPtr(noon)}
			},
		},
		{
			name: "the window ends exactly at the start of the interval: it closes just after", from: noon, to: after,
			wantDated: true, wantCrossing: true, wantChanged: true, build: func(flg *flagdef.InternalFlag) {
				flg.Experimentation = &flagdef.ExperimentationRollout{End: flagspec.UTCPtr(noon)}
			},
		},
		{
			name: "the window ends exactly at the end of the interval: still open", from: before, to: noon,
			wantDated: true, wantCrossing: true, build: func(flg *flagdef.InternalFlag) {
				flg.Experimentation = &flagdef.ExperimentationRollout{End: flagspec.UTCPtr(noon)}
			},
		},
		{
			name: "the experimentation window closes", from: before, to: after, wantDated: true, wantCrossing: true,
			wantChanged: true, build: func(flg *flagdef.InternalFlag) {
				flg.Experimentation = &flagdef.ExperimentationRollout{End: flagspec.UTCPtr(noon)}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			flg := boundaryFlag()
			tt.build(flg)

			assert.Equal(t, tt.wantDated, flg.DependsOnDate())
			assert.Equal(t, tt.wantCrossing, flg.CrossesBoundary(tt.from, tt.to))

			svc := flagdef.NewService()
			require.NoError(t, flg.IsValid(svc))

			_, _, changed := flg.ChangedBetween(svc, tt.from, tt.to)
			assert.Equal(t, tt.wantChanged, changed)
		})
	}
}

// The flag as it is served after a step keeps the types of its values (an integer stays an integer, as the flag file
// gave it) and its span attributes: the copy that the steps are applied on is a copy, not a round trip through JSON.
func TestInternalFlag_EffectiveAt_KeepsTypesAndSpanAttributes(t *testing.T) {
	t.Parallel()

	noon := time.Date(2030, time.January, 1, 12, 0, 0, 0, time.UTC)
	svc := flagdef.NewService()

	flg := &flagdef.InternalFlag{
		Variations: &map[string]*any{"A": new(any(1)), "B": new(any(int64(2)))},
		DefaultRule: &flagdef.Rule{
			VariationResult: new("A"),
		},
		Metadata:       &map[string]any{"limit": 3},
		SpanAttributes: &spanattr.AttributeLists{RequestHeaders: []string{"X-Team"}},
		Scheduled: &[]flagdef.ScheduledStep{{
			Date:        flagspec.UTCPtr(noon),
			DefaultRule: &flagdef.Rule{VariationResult: new("B")},
		}},
	}
	require.NoError(t, flg.IsValid(svc))

	got, err := flg.EffectiveAt(svc, noon.Add(time.Hour))
	require.NoError(t, err)

	assert.Equal(t, 1, *(*got.Variations)["A"])
	assert.Equal(t, int64(2), *(*got.Variations)["B"])
	assert.Equal(t, 3, (*got.Metadata)["limit"])
	assert.Equal(t, flg.SpanAttributes, got.SpanAttributes)
}
