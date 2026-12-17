package flagdef_test

import (
	"reflect"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/pkgs/spanattr"
)

// baseDefinition is a flag that sets every field that a configuration can set.
func baseDefinition() *flagdef.InternalFlag {
	step := time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)

	return &flagdef.InternalFlag{
		Variations:   &map[string]*any{"on": new(any(true)), "off": new(any(false))},
		BucketingKey: new("user"),
		Rules: &[]flagdef.Rule{
			{
				Name:            new("r"),
				Query:           new(`plan eq "pro"`),
				VariationResult: new("on"),
				Percentages:     &map[string]float64{"on": 100},
				ProgressiveRollout: &flagdef.ProgressiveRollout{
					Initial: &flagdef.ProgressiveRolloutStep{Date: flagspec.UTCPtr(step)},
				},
				Disable: new(false),
				OnError: new("skip"),
			},
		},
		DefaultRule:     &flagdef.Rule{VariationResult: new("off")},
		Experimentation: &flagdef.ExperimentationRollout{Start: flagspec.UTCPtr(step)},
		Scheduled: &[]flagdef.ScheduledStep{{
			Date:    flagspec.UTCPtr(step),
			Version: new("v2"),
			Rules:   &[]flagdef.Rule{{Name: new("r")}},
		}},
		TrackEvents: new(true),
		Disable:     new(false),
		Version:     new("v1"),
		Metadata:    &map[string]any{"owner": "squad"},
		SpanAttributes: &spanattr.AttributeLists{
			RequestHeaders: []string{hdrTenantName},
			FlagMetadata:   []string{"owner"},
		},
	}
}

func TestInternalFlag_SameDefinition(t *testing.T) {
	t.Parallel()

	tests := []struct {
		// prepare changes the flag that is compared with, before change changes the other (nil for none).
		prepare func(f *flagdef.InternalFlag)
		change  func(f *flagdef.InternalFlag)
		name    string
		want    bool
	}{
		{name: "no change", change: func(*flagdef.InternalFlag) {}, want: true},
		{name: "variations", change: func(f *flagdef.InternalFlag) { (*f.Variations)["on"] = new(any(1)) }},
		{name: "bucketing key", change: func(f *flagdef.InternalFlag) { f.BucketingKey = new("elsewhere") }},
		{name: "no rules", change: func(f *flagdef.InternalFlag) { f.Rules = nil }},
		{name: "more rules", change: func(f *flagdef.InternalFlag) { *f.Rules = append(*f.Rules, flagdef.Rule{}) }},
		{
			name: "rules reordered",
			prepare: func(f *flagdef.InternalFlag) {
				f.Rules = &[]flagdef.Rule{{Name: new("first")}, {Name: new("second")}}
			},
			change: func(f *flagdef.InternalFlag) {
				f.Rules = &[]flagdef.Rule{{Name: new("second")}, {Name: new("first")}}
			},
		},
		{
			name: "steps reordered",
			prepare: func(f *flagdef.InternalFlag) {
				f.Scheduled = &[]flagdef.ScheduledStep{{Version: new("one")}, {Version: new("two")}}
			},
			change: func(f *flagdef.InternalFlag) {
				f.Scheduled = &[]flagdef.ScheduledStep{{Version: new("two")}, {Version: new("one")}}
			},
		},
		{
			name:    "a pointer to a nil list and a pointer to an empty list are the same",
			prepare: func(f *flagdef.InternalFlag) { f.Rules = new([]flagdef.Rule) },
			change:  func(f *flagdef.InternalFlag) { f.Rules = &[]flagdef.Rule{} },
			want:    true,
		},
		{name: "rule name", change: func(f *flagdef.InternalFlag) { (*f.Rules)[0].Name = new("x") }},
		{name: "rule query", change: func(f *flagdef.InternalFlag) { (*f.Rules)[0].Query = new("plan pr") }},
		{name: "rule variation", change: func(f *flagdef.InternalFlag) { (*f.Rules)[0].VariationResult = new("off") }},
		{name: "rule percentages", change: func(f *flagdef.InternalFlag) { (*(*f.Rules)[0].Percentages)["on"] = 50 }},
		{name: "rule rollout", change: func(f *flagdef.InternalFlag) {
			(*f.Rules)[0].ProgressiveRollout.Initial.Date = nil
		}},
		{name: "rule disable", change: func(f *flagdef.InternalFlag) { (*f.Rules)[0].Disable = new(true) }},
		{name: "rule onError", change: func(f *flagdef.InternalFlag) { (*f.Rules)[0].OnError = new("match") }},
		{
			name:   "rule hash, which the Service that validated the flag derives from the query",
			change: func(f *flagdef.InternalFlag) { (*f.Rules)[0].QueryHash = 7 },
			want:   true,
		},
		{name: "default rule", change: func(f *flagdef.InternalFlag) { f.DefaultRule = nil }},
		{name: "experiment window", change: func(f *flagdef.InternalFlag) { f.Experimentation.Start = nil }},
		{name: "no scheduled", change: func(f *flagdef.InternalFlag) { f.Scheduled = nil }},
		{name: "more steps", change: func(f *flagdef.InternalFlag) {
			*f.Scheduled = append(*f.Scheduled, flagdef.ScheduledStep{})
		}},
		{name: "step date", change: func(f *flagdef.InternalFlag) { (*f.Scheduled)[0].Date = nil }},
		{name: "step flag", change: func(f *flagdef.InternalFlag) { (*f.Scheduled)[0].Version = new("v3") }},
		{name: "track events", change: func(f *flagdef.InternalFlag) { f.TrackEvents = new(false) }},
		{name: "disable", change: func(f *flagdef.InternalFlag) { f.Disable = new(true) }},
		{name: "version", change: func(f *flagdef.InternalFlag) { f.Version = new("v9") }},
		{name: "metadata", change: func(f *flagdef.InternalFlag) { (*f.Metadata)["owner"] = "elsewhere" }},
		{
			name:   "span attributes",
			change: func(f *flagdef.InternalFlag) { f.SpanAttributes.FlagMetadata = []string{teamPlan} },
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			left, changed := baseDefinition(), baseDefinition()
			if tt.prepare != nil {
				tt.prepare(left)
			}

			tt.change(changed)

			assert.Equal(t, tt.want, left.SameDefinition(changed))
		})
	}
}

// A flag that was validated says what the flag that was not validated says, and nil flags are the same only together.
func TestInternalFlag_SameDefinition_Validated(t *testing.T) {
	t.Parallel()

	one := validatedFlag(t, flagdef.NewService(), `plan eq "pro"`, jsonlogicPlanPro)
	other := validatedFlag(t, flagdef.NewService(), `plan eq "pro"`, jsonlogicPlanPro)
	plain := newFlagWithQueries(`plan eq "pro"`, jsonlogicPlanPro)

	assert.True(t, one.SameDefinition(other), "two Services validated it")
	assert.True(t, one.SameDefinition(plain), "validated or not")
	assert.True(t, one.SameDefinition(one))
	assert.False(t, one.SameDefinition(nil))
	assert.False(t, (*flagdef.InternalFlag)(nil).SameDefinition(one))
	assert.True(t, (*flagdef.InternalFlag)(nil).SameDefinition(nil))
}

// SameDefinition reads every field of the flag: this fails when a field is added, until it is compared and listed.
// planField is the derived percentage plan of a rule, which SameDefinition does not read.
const planField = "plan"

func TestInternalFlag_SameDefinition_CoversEveryField(t *testing.T) {
	t.Parallel()

	tests := []struct {
		typ  reflect.Type
		name string
		want []string
	}{
		{
			name: "flag", typ: reflect.TypeFor[flagdef.InternalFlag](),
			want: []string{
				"BucketingKey", "DefaultRule", "Disable", "Experimentation", "Metadata", "Rules", "outcomes",
				"Scheduled", "SpanAttributes", "TrackEvents", "Variations", "Version",
			},
		},
		{
			name: "rule", typ: reflect.TypeFor[flagdef.Rule](),
			want: []string{
				"Disable", "Name", "OnError", "Percentages", "ProgressiveRollout", "Query", "QueryHash", "Resolved", planField,
				"VariationResult",
			},
		},
		{name: "step", typ: reflect.TypeFor[flagdef.ScheduledStep](), want: []string{"Date", "InternalFlag"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var fields []string
			for field := range tt.typ.Fields() {
				fields = append(fields, field.Name)
			}

			assert.ElementsMatch(t, tt.want, fields)
		})
	}
}
