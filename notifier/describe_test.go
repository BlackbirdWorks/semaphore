package notifier_test

import (
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/notifier"
	"github.com/blackbirdworks/semaphore/pkgs/spanattr"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

const (
	aEqOne                      = "a eq 1"
	bEqOne                      = "b eq 1"
	beta                        = "beta"
	disable                     = "Disable"
	growth                      = "growth"
	impossibleToDescribeChanges = "impossible to describe changes"
	owner                       = "owner"
	payments                    = "payments"
)

type describeChangesCase struct {
	name   string
	setup  func(f *flagdef.InternalFlag)
	update func(f *flagdef.InternalFlag)
	want   []string
}

func TestDescribeChanges(t *testing.T) {
	t.Parallel()

	start := time.Date(2026, 10, 5, 9, 0, 0, 0, time.UTC)
	end := start.Add(7 * 24 * time.Hour)
	runDescribeChangesTests(
		t,
		describeChangesCoreCases(start, end),
		describeChangesRuleAndDefaultCases(start, end),
		describeChangesScheduleAndMetaCases(start, end),
	)
}

func describeBaseFlag() *flagdef.InternalFlag {
	return &flagdef.InternalFlag{
		Variations: &map[string]*any{
			"on":                  new(any(true)),
			fixtures.VariationOff: new(any(false)),
		},
		Rules: &[]flagdef.Rule{
			{
				Name:            new("internal"),
				Query:           new(`email ew "@example.com"`),
				VariationResult: new("on"),
			},
			{
				Name:            new(beta),
				Query:           new(`beta eq true`),
				VariationResult: new("on"),
			},
		},
		DefaultRule: &flagdef.Rule{
			Percentages: &map[string]float64{"on": 20, fixtures.VariationOff: 80},
		},
		Version:  new("1.0"),
		Metadata: &map[string]any{owner: payments},
	}
}

func runDescribeChangesTests(t *testing.T, groups ...[]describeChangesCase) {
	t.Helper()

	for _, group := range groups {
		for _, tt := range group {
			t.Run(tt.name, func(t *testing.T) {
				t.Parallel()

				before, after := describeBaseFlag(), describeBaseFlag()
				if tt.setup != nil {
					tt.setup(before)
					tt.setup(after)
				}

				tt.update(after)
				got, err := notifier.DescribeChanges(before, after)
				require.NoError(t, err)
				assert.Equal(t, tt.want, got)
			})
		}
	}
}

func describeChangesCoreCases(start, end time.Time) []describeChangesCase {
	return []describeChangesCase{
		{
			name:   "should describe a disabled flag",
			update: func(f *flagdef.InternalFlag) { f.Disable = new(true) },
			want:   []string{"Flag disabled"},
		},
		{
			name:   "should describe turning off event tracking",
			update: func(f *flagdef.InternalFlag) { f.TrackEvents = new(false) },
			want:   []string{"Event tracking turned off"},
		},
		{
			name: "should describe a percentage change on the default rule",
			update: func(f *flagdef.InternalFlag) {
				f.DefaultRule.Percentages = &map[string]float64{"on": 50, fixtures.VariationOff: 50}
			},
			want: []string{"Default rule now serves `off` 50%, `on` 50% (was `off` 80%, `on` 20%)"},
		},
		{
			name: "should describe a rule added first without reporting the other rules as changed",
			update: func(f *flagdef.InternalFlag) {
				*f.Rules = append([]flagdef.Rule{{
					Name:            new("canada"),
					Query:           new(`country eq "CA"`),
					VariationResult: new(fixtures.VariationOff),
				}}, *f.Rules...)
			},
			want: []string{"Targeting rule `canada` added: serves `off` when `country eq \"CA\"`"},
		},
		{
			name:   "should describe a removed rule",
			update: func(f *flagdef.InternalFlag) { *f.Rules = (*f.Rules)[:1] },
			want:   []string{"Targeting rule `beta` removed"},
		},
		{
			name: "should describe an edited rule query and result",
			update: func(f *flagdef.InternalFlag) {
				(*f.Rules)[1].Query = new(`beta eq true and country eq "US"`)
				(*f.Rules)[1].VariationResult = nil
				(*f.Rules)[1].Percentages = &map[string]float64{"on": 10, fixtures.VariationOff: 90}
			},
			want: []string{
				"Targeting rule `beta` now matches `beta eq true and country eq \"US\"` (was `beta eq true`)",
				"Targeting rule `beta` now serves `off` 90%, `on` 10% (was `on`)",
			},
		},
		{
			name:   "should describe a disabled rule",
			update: func(f *flagdef.InternalFlag) { (*f.Rules)[0].Disable = new(true) },
			want:   []string{"Targeting rule `internal` disabled"},
		},
		{
			name: "should describe reordered rules",
			update: func(f *flagdef.InternalFlag) {
				*f.Rules = []flagdef.Rule{(*f.Rules)[1], (*f.Rules)[0]}
			},
			want: []string{"Targeting rules reordered: `beta`, `internal`"},
		},
		{
			name: "should pair unnamed rules by position",
			update: func(f *flagdef.InternalFlag) {
				f.Rules = &[]flagdef.Rule{{
					Query:           new(`plan eq "pro"`),
					VariationResult: new("on"),
				}}
			},
			want: []string{
				"Targeting rule #1 added: serves `on` when `plan eq \"pro\"`",
				"Targeting rule `internal` removed",
				"Targeting rule `beta` removed",
			},
		},
		{
			name: "should describe variation changes",
			update: func(f *flagdef.InternalFlag) {
				(*f.Variations)["on"] = new(any("enabled"))
				(*f.Variations)["legacy"] = new(any(map[string]any{"color": "blue"}))
				delete(*f.Variations, fixtures.VariationOff)
			},
			want: []string{
				"Variation `legacy` added: `{\"color\":\"blue\"}`",
				"Variation `off` removed (was `false`)",
				"Variation `on` changed from `true` to `\"enabled\"`",
			},
		},
		{
			name: "should describe a progressive rollout on the default rule",
			update: func(f *flagdef.InternalFlag) {
				f.DefaultRule = &flagdef.Rule{ProgressiveRollout: &flagdef.ProgressiveRollout{
					Initial: &flagdef.ProgressiveRolloutStep{
						Variation:  new(fixtures.VariationOff),
						Percentage: new(float64(0)),
						Date:       flagspec.UTCPtr(start),
					},
					End: &flagdef.ProgressiveRolloutStep{
						Variation:  new("on"),
						Percentage: new(float64(100)),
						Date:       flagspec.UTCPtr(end),
					},
				}}
			},
			want: []string{
				"Default rule now serves a progressive rollout from `off` 0% on 2026-10-05 09:00 UTC " +
					"to `on` 100% on 2026-10-12 09:00 UTC (was `off` 80%, `on` 20%)",
			},
		},
		{
			name: "should describe a new experimentation window",
			update: func(f *flagdef.InternalFlag) {
				f.Experimentation = &flagdef.ExperimentationRollout{
					Start: flagspec.UTCPtr(start),
					End:   flagspec.UTCPtr(end),
				}
			},
			want: []string{"Experimentation scheduled from 2026-10-05 09:00 UTC to 2026-10-12 09:00 UTC"},
		},
		{
			name: "should describe version, bucketing key and metadata changes",
			update: func(f *flagdef.InternalFlag) {
				f.Version = new("1.1")
				f.BucketingKey = new("teamId")
				f.Metadata = &map[string]any{owner: growth, "jira": "PAY-123"}
			},
			want: []string{
				"Version changed from `1.0` to `1.1`",
				"Bucketing key set to `teamId`",
				"Metadata `jira` added: `\"PAY-123\"`",
				"Metadata `owner` changed from `\"payments\"` to `\"growth\"`",
			},
		},
		{
			name: "should describe a new scheduled rollout",
			update: func(f *flagdef.InternalFlag) {
				f.Scheduled = &[]flagdef.ScheduledStep{
					{Date: flagspec.UTCPtr(start), Disable: new(false)},
					{Date: flagspec.UTCPtr(end), Disable: new(true)},
				}
			},
			want: []string{
				"Scheduled step on 2026-10-05 09:00 UTC added: Flag enabled",
				"Scheduled step on 2026-10-12 09:00 UTC added: Flag disabled",
			},
		},
		{
			name: "should describe a moved scheduled step",
			setup: func(f *flagdef.InternalFlag) {
				f.Scheduled = &[]flagdef.ScheduledStep{
					{Date: flagspec.UTCPtr(start), Disable: new(true)},
				}
			},
			update: func(f *flagdef.InternalFlag) { (*f.Scheduled)[0].Date = flagspec.UTCPtr(end) },
			want:   []string{"Scheduled step moved from 2026-10-05 09:00 UTC to 2026-10-12 09:00 UTC"},
		},
		{
			name: "should describe what an edited scheduled step sets",
			setup: func(f *flagdef.InternalFlag) {
				f.Scheduled = &[]flagdef.ScheduledStep{
					{Date: flagspec.UTCPtr(start), Disable: new(true)},
				}
			},
			update: func(f *flagdef.InternalFlag) {
				(*f.Scheduled)[0].Disable = nil
				(*f.Scheduled)[0].Rules = &[]flagdef.Rule{{
					Name:        new(beta),
					Percentages: &map[string]float64{"on": 100},
				}}
			},
			want: []string{
				"Scheduled step on 2026-10-05 09:00 UTC: Flag: `disable: true` no longer set",
				"Scheduled step on 2026-10-05 09:00 UTC: Targeting rule `beta` updated with `on` 100%",
			},
		},
		{
			name: "should describe a removed scheduled step",
			setup: func(f *flagdef.InternalFlag) {
				f.Scheduled = &[]flagdef.ScheduledStep{
					{Date: flagspec.UTCPtr(start), Disable: new(true)},
					{Date: flagspec.UTCPtr(end), Disable: new(false)},
				}
			},
			update: func(f *flagdef.InternalFlag) { *f.Scheduled = (*f.Scheduled)[:1] },
			want:   []string{"Scheduled step on 2026-10-12 09:00 UTC removed"},
		},
		{
			name: "should describe a renamed rule",
			update: func(f *flagdef.InternalFlag) {
				(*f.Rules)[1].Name = new("beta-users")
			},
			want: []string{"Targeting rule `beta` renamed to `beta-users`"},
		},
		{
			name: "should describe naming an unnamed rule",
			setup: func(f *flagdef.InternalFlag) {
				(*f.Rules)[1].Name = nil
			},
			update: func(f *flagdef.InternalFlag) {
				(*f.Rules)[1].Name = new(beta)
			},
			want: []string{"Targeting rule #2 renamed to `beta`"},
		},
	}
}

func describeChangesRuleAndDefaultCases(start, end time.Time) []describeChangesCase {
	return []describeChangesCase{
		{
			name:   "should describe an onError added to a rule",
			update: func(f *flagdef.InternalFlag) { (*f.Rules)[0].OnError = new("match") },
			want:   []string{"Targeting rule `internal` onError set to `match`"},
		},
		{
			name: "should describe an onError changed on a rule",
			setup: func(f *flagdef.InternalFlag) {
				(*f.Rules)[0].OnError = new("match")
			},
			update: func(f *flagdef.InternalFlag) { (*f.Rules)[0].OnError = new("skip") },
			want:   []string{"Targeting rule `internal` onError changed from `match` to `skip`"},
		},
		{
			name:   "should describe a value written out that is already the default",
			update: func(f *flagdef.InternalFlag) { f.Disable = new(false) },
			want:   []string{"Flag: `disable: false` added (already the default)"},
		},
		{
			name: "should describe a default value removed from a rule",
			setup: func(f *flagdef.InternalFlag) {
				(*f.Rules)[0].Disable = new(false)
			},
			update: func(f *flagdef.InternalFlag) { (*f.Rules)[0].Disable = nil },
			want:   []string{"Targeting rule `internal`: `disable: false` removed (already the default)"},
		},
		{
			name: "should describe default rule fields that evaluation ignores",
			update: func(f *flagdef.InternalFlag) {
				f.DefaultRule.Query = new(`country eq "FR"`)
				f.DefaultRule.Disable = new(true)
			},
			want: []string{
				"Default rule query set to `country eq \"FR\"` (ignored for the default rule)",
				"Default rule disabled (ignored for the default rule)",
			},
		},
		{
			name: "should describe every change when several fields change together",
			update: func(f *flagdef.InternalFlag) {
				f.Disable = new(true)
				f.DefaultRule.Name = new("default")
			},
			want: []string{"Flag disabled", "Default rule name set to `default`"},
		},
		{
			name:   "should describe a renamed default rule",
			update: func(f *flagdef.InternalFlag) { f.DefaultRule.Name = new("default") },
			want:   []string{"Default rule name set to `default`"},
		},
		{
			name: "should show seconds so close dates do not read the same",
			update: func(f *flagdef.InternalFlag) {
				f.Version = new("1.1")
				f.Experimentation = &flagdef.ExperimentationRollout{End: flagspec.UTCPtr(start.Add(50 * time.Second))}
			},
			setup: func(f *flagdef.InternalFlag) {
				f.Experimentation = &flagdef.ExperimentationRollout{End: flagspec.UTCPtr(start.Add(10 * time.Second))}
			},
			want: []string{
				"Version changed from `1.0` to `1.1`",
				"Experimentation now runs until 2026-10-05 09:00:50 UTC (was until 2026-10-05 09:00:10 UTC)",
			},
		},
		{
			name: "should keep a rule named like a position apart from the unnamed rule at that position",
			setup: func(f *flagdef.InternalFlag) {
				f.Rules = &[]flagdef.Rule{
					{Name: new("#2"), Query: new(aEqOne), VariationResult: new("on")},
					{Query: new(bEqOne), VariationResult: new("on")},
				}
			},
			update: func(f *flagdef.InternalFlag) {
				(*f.Rules)[0].VariationResult = new(fixtures.VariationOff)
			},
			want: []string{"Targeting rule `#2` now serves `off` (was `on`)"},
		},
		{
			name: "should pair rules sharing a name by position",
			setup: func(f *flagdef.InternalFlag) {
				f.Rules = &[]flagdef.Rule{
					{Name: new(beta), Query: new(aEqOne), VariationResult: new("on")},
					{Name: new(beta), Query: new(bEqOne), VariationResult: new("on")},
				}
			},
			update: func(f *flagdef.InternalFlag) {
				(*f.Rules)[1].VariationResult = new(fixtures.VariationOff)
			},
			want: []string{"Targeting rule #2 now serves `off` (was `on`)"},
		},
		{
			name: "should describe a scheduled step as a partial update",
			update: func(f *flagdef.InternalFlag) {
				f.Scheduled = &[]flagdef.ScheduledStep{{
					Date: flagspec.UTCPtr(start),
					Rules: &[]flagdef.Rule{{
						Name:  new(beta),
						Query: new(`beta eq true and plan eq "pro"`),
					}},
					DefaultRule: &flagdef.Rule{Percentages: &map[string]float64{"on": 50, fixtures.VariationOff: -1}},
					Metadata:    &map[string]any{owner: growth},
				}}
			},
			want: []string{
				"Scheduled step on 2026-10-05 09:00 UTC added: " +
					"Targeting rule `beta` updated with query `beta eq true and plan eq \"pro\"`; " +
					"Default rule updated with `off` removed from the percentages, `on` 50%; " +
					"Metadata `owner` set to `\"growth\"` (not applied by scheduled steps)",
			},
		},
		{
			name: "should describe a step that stops updating a rule",
			setup: func(f *flagdef.InternalFlag) {
				f.Scheduled = &[]flagdef.ScheduledStep{{
					Date:  flagspec.UTCPtr(start),
					Rules: &[]flagdef.Rule{{Name: new(beta), VariationResult: new(fixtures.VariationOff)}},
				}}
			},
			update: func(f *flagdef.InternalFlag) { (*f.Scheduled)[0].Rules = nil },
			want:   []string{"Scheduled step on 2026-10-05 09:00 UTC: Targeting rule `beta` no longer changed"},
		},
		{
			name: "should describe a variation the rule does not serve from",
			setup: func(f *flagdef.InternalFlag) {
				f.DefaultRule.VariationResult = new("on")
			},
			update: func(f *flagdef.InternalFlag) { f.DefaultRule.VariationResult = new(fixtures.VariationOff) },
			want: []string{
				"Default rule variation changed from `\"on\"` to `\"off\"` (not used: the rule serves percentages)",
			},
		},
		{
			name:   "should describe empty percentages",
			setup:  func(f *flagdef.InternalFlag) { (*f.Rules)[0].Percentages = nil },
			update: func(f *flagdef.InternalFlag) { (*f.Rules)[0].Percentages = &map[string]float64{} },
			want: []string{
				"Targeting rule `internal` percentages changed from `null` to `{}` (not used: empty percentages are ignored)",
			},
		},
		{
			name: "should describe a step that sets only the experimentation end",
			update: func(f *flagdef.InternalFlag) {
				f.Scheduled = &[]flagdef.ScheduledStep{{
					Date:            flagspec.UTCPtr(start),
					Experimentation: &flagdef.ExperimentationRollout{End: flagspec.UTCPtr(end)},
				}}
			},
			want: []string{
				"Scheduled step on 2026-10-05 09:00 UTC added: Experimentation end set to 2026-10-12 09:00 UTC",
			},
		},
		{
			name:   "should describe a removed version and bucketing key",
			setup:  func(f *flagdef.InternalFlag) { f.BucketingKey = new("teamId") },
			update: func(f *flagdef.InternalFlag) { f.Version = nil; f.BucketingKey = nil },
			want:   []string{"Version removed (was `1.0`)", "Bucketing key removed (was `teamId`)"},
		},
		{
			name:   "should describe a removed metadata key",
			update: func(f *flagdef.InternalFlag) { f.Metadata = nil },
			want:   []string{"Metadata `owner` removed (was `\"payments\"`)"},
		},
		{
			name:  "should describe a rule query added and removed",
			setup: func(f *flagdef.InternalFlag) { (*f.Rules)[1].Query = nil },
			update: func(f *flagdef.InternalFlag) {
				(*f.Rules)[0].Query = nil
				(*f.Rules)[1].Query = new(`plan eq "pro"`)
			},
			want: []string{
				"Targeting rule `internal` now matches everyone (was `email ew \"@example.com\"`)",
				"Targeting rule `beta` now matches `plan eq \"pro\"` (was matching everyone)",
			},
		},
		{
			name: "should describe a disabled rule added with no variation",
			update: func(f *flagdef.InternalFlag) {
				*f.Rules = append(*f.Rules, flagdef.Rule{Name: new("draft"), Disable: new(true)})
			},
			want: []string{"Targeting rule `draft` added: serves no variation (disabled)"},
		},
		{
			name: "should describe a removed default rule query",
			setup: func(f *flagdef.InternalFlag) {
				f.DefaultRule.Query = new(aEqOne)
			},
			update: func(f *flagdef.InternalFlag) { f.DefaultRule.Query = nil },
			want:   []string{"Default rule query removed (was `a eq 1`) (ignored for the default rule)"},
		},
		{
			name:   "should describe a removed default rule",
			update: func(f *flagdef.InternalFlag) { f.DefaultRule = nil },
			want:   []string{"Default rule removed (was serving `off` 80%, `on` 20%)"},
		},
		{
			name:   "should describe a new default rule",
			setup:  func(f *flagdef.InternalFlag) { f.DefaultRule = nil },
			update: func(f *flagdef.InternalFlag) { f.DefaultRule = &flagdef.Rule{VariationResult: new("on")} },
			want:   []string{"Default rule set to serve `on`"},
		},
		{
			name: "should describe a variation that a progressive rollout overrides",
			setup: func(f *flagdef.InternalFlag) {
				f.DefaultRule = &flagdef.Rule{
					VariationResult: new("on"),
					ProgressiveRollout: &flagdef.ProgressiveRollout{
						End: &flagdef.ProgressiveRolloutStep{Variation: new("on")},
					},
				}
			},
			update: func(f *flagdef.InternalFlag) { f.DefaultRule.VariationResult = new(fixtures.VariationOff) },
			want: []string{
				"Default rule variation changed from `\"on\"` to `\"off\"` (not used: the rule serves a progressive rollout)",
			},
		},
	}
}

func describeChangesScheduleAndMetaCases(start, end time.Time) []describeChangesCase {
	return []describeChangesCase{
		{
			name: "should describe experimentation windows with one date or none",
			setup: func(f *flagdef.InternalFlag) {
				f.Experimentation = &flagdef.ExperimentationRollout{Start: flagspec.UTCPtr(start)}
			},
			update: func(f *flagdef.InternalFlag) { f.Experimentation = &flagdef.ExperimentationRollout{} },
			want:   []string{"Experimentation now runs with no dates (was from 2026-10-05 09:00 UTC)"},
		},
		{
			name: "should describe a step that changes rules, the default rule and variations",
			setup: func(f *flagdef.InternalFlag) {
				f.Scheduled = &[]flagdef.ScheduledStep{{
					Date:        flagspec.UTCPtr(start),
					Version:     new("2.0"),
					Variations:  &map[string]*any{"legacy": new(any("x"))},
					Rules:       &[]flagdef.Rule{{Name: new(beta), VariationResult: new("on")}},
					DefaultRule: &flagdef.Rule{VariationResult: new("on")},
					Experimentation: &flagdef.ExperimentationRollout{
						Start: flagspec.UTCPtr(start),
						End:   flagspec.UTCPtr(end),
					},
				}}
			},
			update: func(f *flagdef.InternalFlag) {
				step := &(*f.Scheduled)[0]
				step.Version = nil
				step.Variations = &map[string]*any{"next": new(any("y"))}
				step.Rules = &[]flagdef.Rule{
					{Name: new(beta), VariationResult: new(fixtures.VariationOff), Disable: new(false)},
				}
				step.DefaultRule = nil
				step.Experimentation = &flagdef.ExperimentationRollout{End: flagspec.UTCPtr(end.Add(time.Hour))}
			},
			want: []string{
				"Scheduled step on 2026-10-05 09:00 UTC: Version no longer set",
				"Scheduled step on 2026-10-05 09:00 UTC: Variation `legacy` no longer set",
				"Scheduled step on 2026-10-05 09:00 UTC: Variation `next` set to `\"y\"`",
				"Scheduled step on 2026-10-05 09:00 UTC: Targeting rule `beta` now updated with variation `off`, `disable: fa" +
					"lse` (was variation `on`)",
				"Scheduled step on 2026-10-05 09:00 UTC: Default rule no longer changed",
				"Scheduled step on 2026-10-05 09:00 UTC: Experimentation start no longer set",
				"Scheduled step on 2026-10-05 09:00 UTC: Experimentation end changed from 2026-10-12 09:00 UTC to 2026-10-12 " +
					"10:00 UTC",
			},
		},
		{
			name: "should describe a step that starts updating the default rule",
			setup: func(f *flagdef.InternalFlag) {
				f.Scheduled = &[]flagdef.ScheduledStep{{Date: flagspec.UTCPtr(start), DefaultRule: &flagdef.Rule{}}}
			},
			update: func(f *flagdef.InternalFlag) {
				(*f.Scheduled)[0].DefaultRule = &flagdef.Rule{
					ProgressiveRollout: &flagdef.ProgressiveRollout{
						Initial: &flagdef.ProgressiveRolloutStep{Percentage: new(float64(10))},
						End:     &flagdef.ProgressiveRolloutStep{},
					},
				}
			},
			want: []string{
				"Scheduled step on 2026-10-05 09:00 UTC: Default rule now updated with a progressive rollout from 10% to an u" +
					"nset step (was nothing)",
			},
		},
		{
			name: "should describe a step without a date and a nested schedule",
			update: func(f *flagdef.InternalFlag) {
				f.Scheduled = &[]flagdef.ScheduledStep{{
					DefaultRule: &flagdef.Rule{},
					Scheduled:   &[]flagdef.ScheduledStep{{Date: flagspec.UTCPtr(end)}},
				}}
			},
			want: []string{
				"Scheduled step #1 added: Default rule updated with nothing; Scheduled rollout changed (not applied by schedu" +
					"led steps)",
			},
		},
		{
			name:   "should describe a variation with no value",
			update: func(f *flagdef.InternalFlag) { (*f.Variations)["empty"] = nil },
			want:   []string{"Variation `empty` added: `null`"},
		},
		{
			name: "should pair scheduled steps by date when one is inserted before the others",
			setup: func(f *flagdef.InternalFlag) {
				f.Scheduled = &[]flagdef.ScheduledStep{
					{Date: flagspec.UTCPtr(end), Disable: new(true)},
				}
			},
			update: func(f *flagdef.InternalFlag) {
				*f.Scheduled = append([]flagdef.ScheduledStep{
					{Date: flagspec.UTCPtr(start), Disable: new(false)},
				}, *f.Scheduled...)
			},
			want: []string{"Scheduled step on 2026-10-05 09:00 UTC added: Flag enabled"},
		},
		{
			name: "should pair reordered scheduled steps by date",
			setup: func(f *flagdef.InternalFlag) {
				f.Scheduled = &[]flagdef.ScheduledStep{
					{Date: flagspec.UTCPtr(start), Disable: new(false)},
					{Date: flagspec.UTCPtr(end), Disable: new(true)},
				}
			},
			update: func(f *flagdef.InternalFlag) {
				(*f.Scheduled)[0], (*f.Scheduled)[1] = (*f.Scheduled)[1], (*f.Scheduled)[0]
			},
			want: nil,
		},
		{
			name:   "should keep backticks in a value inside the inline code",
			update: func(f *flagdef.InternalFlag) { (*f.Rules)[1].Query = new("name eq `x`") },
			want:   []string{"Targeting rule `beta` now matches `` name eq `x` `` (was `beta eq true`)"},
		},
		{
			name:   "should pad inline code when a value starts with a backtick",
			update: func(f *flagdef.InternalFlag) { f.Version = new("`1.1``") },
			want:   []string{"Version changed from `1.0` to ``` `1.1`` ```"},
		},
		{
			name:  "should say a rule that stays disabled is disabled when what it serves changes",
			setup: func(f *flagdef.InternalFlag) { (*f.Rules)[1].Disable = new(true) },
			update: func(f *flagdef.InternalFlag) {
				(*f.Rules)[1].VariationResult = new(fixtures.VariationOff)
			},
			want: []string{"Targeting rule `beta` now serves `off` (was `on`) (the rule is disabled)"},
		},
		{
			name: "should describe rules reordered in a scheduled step",
			setup: func(f *flagdef.InternalFlag) {
				f.Scheduled = &[]flagdef.ScheduledStep{{
					Date: flagspec.UTCPtr(start),
					Rules: &[]flagdef.Rule{
						{Name: new("a"), Query: new(aEqOne), VariationResult: new("on")},
						{Name: new("b"), Query: new(bEqOne), VariationResult: new(fixtures.VariationOff)},
					},
				}}
			},
			update: func(f *flagdef.InternalFlag) {
				rules := (*f.Scheduled)[0].Rules
				(*rules)[0], (*rules)[1] = (*rules)[1], (*rules)[0]
			},
			want: []string{"Scheduled step on 2026-10-05 09:00 UTC: Targeting rules reordered: `b`, `a`"},
		},
		{
			name: "should show negative percentages outside scheduled steps",
			update: func(f *flagdef.InternalFlag) {
				f.DefaultRule.Percentages = &map[string]float64{"on": -1, fixtures.VariationOff: 101}
			},
			want: []string{"Default rule now serves `off` 101%, `on` -1% (was `off` 80%, `on` 20%)"},
		},
		{
			name: "should not list updatedBy among the metadata changes",
			setup: func(f *flagdef.InternalFlag) {
				f.Metadata = &map[string]any{owner: payments, notifier.UpdatedByMetadataKey: "john"}
			},
			update: func(f *flagdef.InternalFlag) {
				f.Metadata = &map[string]any{owner: growth, notifier.UpdatedByMetadataKey: fixtures.UserJane}
			},
			want: []string{"Metadata `owner` changed from `\"payments\"` to `\"growth\"`"},
		},
		{
			name:   "should not list an added updatedBy",
			update: func(f *flagdef.InternalFlag) { (*f.Metadata)[notifier.UpdatedByMetadataKey] = fixtures.UserJane },
			want:   nil,
		},
		{
			name:   "should return nothing for an unchanged flag",
			update: func(_ *flagdef.InternalFlag) {},
			want:   nil,
		},
	}
}

func TestChangeList(t *testing.T) {
	t.Parallel()

	changes := func(n int) []string {
		list := make([]string, n)
		for i := range list {
			list[i] = fmt.Sprintf("change %d", i+1)
		}

		return list
	}

	tests := []struct {
		name      string
		want      string
		changes   []string
		maxLength int
	}{
		{name: "should list changes with the bullet", changes: changes(2), want: "• change 1\n• change 2"},
		{
			name:    "should list every change at the limit",
			changes: changes(50),
			want:    notifier.ChangeList(changes(50)[:50], "• ", 0),
		},
		{
			name:    "should count changes over the limit",
			changes: changes(51),
			want:    notifier.ChangeList(changes(50), "• ", 0) + "\n…and 1 more change",
		},
		{
			name:      "should drop changes to stay within the maximum length",
			changes:   changes(3),
			maxLength: 31,
			want:      "• change 1\n…and 2 more changes",
		},
		{name: "should return nothing when there is no change", changes: []string{}, want: ""},
		{
			name:      "should return nothing when not even the summary fits",
			changes:   changes(1),
			maxLength: 1,
			want:      "",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, notifier.ChangeList(tt.changes, "• ", tt.maxLength))
		})
	}
}

// otherFlag is a [flag.Flag] that is not a *flag.InternalFlag.
type otherFlag struct{ flagdef.Flag }

// Internal says that the flag has no internal flag inside.
func (otherFlag) Internal() *flagdef.InternalFlag { return nil }

func TestDescribeChanges_unsupportedFlag(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		before, after flagdef.Flag
		wantErr       string
	}{
		{
			name:    "should refuse another flag type before",
			before:  otherFlag{},
			after:   &flagdef.InternalFlag{},
			wantErr: impossibleToDescribeChanges,
		},
		{
			name:    "should refuse another flag type after",
			before:  &flagdef.InternalFlag{},
			after:   otherFlag{},
			wantErr: impossibleToDescribeChanges,
		},
		{
			name:    "should refuse a nil flag",
			before:  (*flagdef.InternalFlag)(nil),
			after:   &flagdef.InternalFlag{},
			wantErr: impossibleToDescribeChanges,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := notifier.DescribeChanges(tt.before, tt.after)
			assert.Nil(t, got)
			assert.ErrorContains(t, err, tt.wantErr)
		})
	}
}

// DescribeChanges has no generic fallback, so a field added to the flag format must get
// its own sentence. This test fails until the new field is handled and listed here.
func TestDescribeChanges_coversEveryField(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		typ         reflect.Type
		wantHandled []string
	}{
		{
			name: fixtures.FlagKeyBare,
			typ:  reflect.TypeFor[flagdef.InternalFlag](),
			wantHandled: []string{"BucketingKey", "DefaultRule", disable, "Experimentation", "Metadata",
				"Rules", "Scheduled", "SpanAttributes", "TrackEvents", "Variations", "Version"},
		},
		{
			name: "rule",
			typ:  reflect.TypeFor[flagdef.Rule](),
			wantHandled: []string{
				disable,
				"Name",
				"OnError",
				"Percentages",
				"ProgressiveRollout",
				"Query",
				"QueryHash",
				"Resolved",
				"VariationResult",
			},
		},
		{
			name:        "progressive rollout",
			typ:         reflect.TypeFor[flagdef.ProgressiveRollout](),
			wantHandled: []string{"End", "Initial"},
		},
		{
			name:        "progressive rollout step",
			typ:         reflect.TypeFor[flagdef.ProgressiveRolloutStep](),
			wantHandled: []string{"Date", "Percentage", "Variation"},
		},
		{
			name:        "experimentation",
			typ:         reflect.TypeFor[flagdef.ExperimentationRollout](),
			wantHandled: []string{"End", "Start"},
		},
		{
			name:        "scheduled step",
			typ:         reflect.TypeFor[flagdef.ScheduledStep](),
			wantHandled: []string{"Date", "InternalFlag"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fields := make([]string, 0, tt.typ.NumField())
			for field := range tt.typ.Fields() {
				if field.IsExported() {
					fields = append(fields, field.Name)
				}
			}

			assert.ElementsMatch(t, tt.wantHandled, fields)
		})
	}
}

func TestDescribeChangesPlain(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		update func(f *flagdef.InternalFlag)
		want   []string
	}{
		{
			name: "should describe changes without inline code",
			update: func(f *flagdef.InternalFlag) {
				f.DefaultRule = &flagdef.Rule{VariationResult: new("on")}
			},
			want: []string{"Default rule now serves on (was off)"},
		},
		{
			name:   "should keep backticks that are part of a value",
			update: func(f *flagdef.InternalFlag) { f.Metadata = &map[string]any{owner: "a`"} },
			want:   []string{"Metadata owner changed from \"a\" to \"a`\""},
		},
		{
			name: "should describe the span attributes of a flag",
			update: func(f *flagdef.InternalFlag) {
				f.SpanAttributes = &spanattr.AttributeLists{RequestHeaders: []string{"x-a", "x-b"}}
			},
			want: []string{"Span attributes requestHeaders added: x-a, x-b"},
		},
		{
			name: "should escape the metadata keys of the span attributes",
			update: func(f *flagdef.InternalFlag) {
				f.SpanAttributes = &spanattr.AttributeLists{FlagMetadata: []string{"squad", "a`b", "line\nbreak"}}
			},
			want: []string{"Span attributes flagMetadata added: squad, \"a`b\", \"line\\nbreak\""},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			before := &flagdef.InternalFlag{
				DefaultRule: &flagdef.Rule{VariationResult: new(fixtures.VariationOff)},
				Metadata:    &map[string]any{owner: "a"},
			}
			after := &flagdef.InternalFlag{
				DefaultRule: &flagdef.Rule{VariationResult: new(fixtures.VariationOff)},
				Metadata:    &map[string]any{owner: "a"},
			}
			tt.update(after)
			got, err := notifier.DescribeChangesPlain(before, after)
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestUpdatedBy(t *testing.T) {
	t.Parallel()

	withMetadata := func(metadata map[string]any) *flagdef.InternalFlag {
		return &flagdef.InternalFlag{Metadata: &metadata}
	}

	tests := []struct {
		name       string
		flag       flagdef.Flag
		want       string
		wantSuffix string
	}{
		{
			name:       "should return the name when updatedBy is set",
			flag:       withMetadata(map[string]any{notifier.UpdatedByMetadataKey: fixtures.UserJane}),
			want:       fixtures.UserJane,
			wantSuffix: " by jane",
		},
		{
			name: "should return nothing when updatedBy is absent",
			flag: withMetadata(map[string]any{owner: payments}),
		},
		{name: "should return nothing without metadata", flag: &flagdef.InternalFlag{}},
		{
			name: "should return nothing when updatedBy is empty",
			flag: withMetadata(map[string]any{notifier.UpdatedByMetadataKey: ""}),
		},
		{
			name: "should return nothing when updatedBy is blank",
			flag: withMetadata(map[string]any{notifier.UpdatedByMetadataKey: "  "}),
		},
		{
			name: "should return nothing when updatedBy is not a string",
			flag: withMetadata(map[string]any{notifier.UpdatedByMetadataKey: 42}),
		},
		{name: "should return nothing for a nil flag", flag: (*flagdef.InternalFlag)(nil)},
		{name: "should return nothing for another flag type", flag: otherFlag{}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, notifier.UpdatedBy(tt.flag))
			assert.Equal(t, tt.wantSuffix, notifier.UpdatedBySuffix(tt.flag))
		})
	}
}
