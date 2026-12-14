package flagdef_test

import (
	"bytes"
	"fmt"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
)

const (
	valueOld = "old"
	valueNew = "new"
	tierVIP  = "vip"
	vipRule  = "vip-rule"
)

// boundaryFlag is a flag that serves "old" through the variation A and "new" through B.
func boundaryFlag() *flagdef.InternalFlag {
	return &flagdef.InternalFlag{
		Variations:  &map[string]*any{"A": new(any(valueOld)), "B": new(any(valueNew))},
		DefaultRule: &flagdef.Rule{Name: new("default"), VariationResult: new("A")},
	}
}

// evaluateAt evaluates the flag for the user at the date, as a client that sends currentDateTime does.
func evaluateAt(svc *flagdef.Service, flg *flagdef.InternalFlag, key, tier string, date time.Time) (any, string) {
	ctx := atDate(ffcontext.NewEvaluationContext(key), date)
	if tier != "" {
		ctx.AddCustomAttribute("tier", tier)
	}

	value, details := flg.Value("f", ctx, flagdef.Context{Service: svc, DefaultSdkValue: sdkDefault})

	return value, details.Reason
}

// The step of a scheduled rollout applies at its date, to the nanosecond: one nanosecond before it the flag is as
// it was, at the date and after it the step is applied. GO Feature Flag decides the same way: a step is due when
// its date is before the evaluation date or equal to it (isStepDue here, internal_flag.go:231-233 there).
func TestInternalFlag_Value_StepBoundary(t *testing.T) {
	t.Parallel()

	step := clocktest.Instant().Add(time.Hour)

	tests := []struct {
		name       string
		step       flagdef.ScheduledStep
		tier       string
		wantBefore any
		wantAfter  any
		wantReason string
	}{
		{
			name: whereDefaultRule, step: flagdef.ScheduledStep{
				DefaultRule: &flagdef.Rule{Name: new("default"), VariationResult: new("B")},
			},
			wantBefore: valueOld, wantAfter: valueNew, wantReason: flagdef.ReasonStatic,
		},
		{
			name: "disable", step: flagdef.ScheduledStep{Disable: new(true)},
			wantBefore: valueOld, wantAfter: sdkDefault, wantReason: flagdef.ReasonDisabled,
		},
		{
			name: "variations", step: flagdef.ScheduledStep{
				InternalFlag: flagdef.InternalFlag{Variations: &map[string]*any{"A": new(any("renamed"))}},
			},
			wantBefore: valueOld, wantAfter: "renamed", wantReason: flagdef.ReasonStatic,
		},
		{
			name: "targeting", tier: tierVIP, step: flagdef.ScheduledStep{
				InternalFlag: flagdef.InternalFlag{Rules: &[]flagdef.Rule{{
					Name: new(vipRule), Query: new(`tier eq "vip"`), VariationResult: new("B"),
				}}},
			},
			wantBefore: valueOld, wantAfter: valueNew, wantReason: flagdef.ReasonTargetingMatch,
		},
		{
			name: "experimentation that has not started", step: flagdef.ScheduledStep{
				InternalFlag: flagdef.InternalFlag{
					Experimentation: &flagdef.ExperimentationRollout{Start: flagspec.UTCPtr(step.Add(time.Hour))},
				},
			},
			wantBefore: valueOld, wantAfter: sdkDefault, wantReason: flagdef.ReasonDisabled,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			flg := boundaryFlag()
			tt.step.Date = flagspec.UTCPtr(step)
			flg.Scheduled = &[]flagdef.ScheduledStep{tt.step}

			svc := flagdef.NewService()

			for _, probe := range []struct {
				at   time.Time
				want any
				name string
			}{
				{name: "a nanosecond before", at: step.Add(-time.Nanosecond), want: tt.wantBefore},
				{name: "at the date", at: step, want: tt.wantAfter},
				{name: "a nanosecond after", at: step.Add(time.Nanosecond), want: tt.wantAfter},
			} {
				value, reason := evaluateAt(svc, flg, "u", tt.tier, probe.at)
				assert.Equal(t, probe.want, value, probe.name)

				if probe.want == tt.wantAfter {
					assert.Equal(t, tt.wantReason, reason, probe.name)
				}
			}
		})
	}
}

// The steps apply by date, whatever their order in the file: the latest due step wins, and a step that is not due is
// not applied even when it is declared before a due one.
func TestInternalFlag_Value_StepsOutOfOrder(t *testing.T) {
	t.Parallel()

	base := clocktest.Instant()
	stepTo := func(date time.Time, variation string) flagdef.ScheduledStep {
		return flagdef.ScheduledStep{
			Date:        flagspec.UTCPtr(date),
			DefaultRule: &flagdef.Rule{Name: new("default"), VariationResult: new(variation)},
		}
	}

	tests := []struct {
		at    time.Time
		want  any
		name  string
		steps []flagdef.ScheduledStep
	}{
		{
			name:  "declared newest first, both due: the newest date wins",
			steps: []flagdef.ScheduledStep{stepTo(base.Add(2*time.Hour), "B"), stepTo(base.Add(time.Hour), "A")},
			at:    base.Add(3 * time.Hour), want: valueNew,
		},
		{
			name:  "declared oldest first, both due: the newest date wins",
			steps: []flagdef.ScheduledStep{stepTo(base.Add(time.Hour), "A"), stepTo(base.Add(2*time.Hour), "B")},
			at:    base.Add(3 * time.Hour), want: valueNew,
		},
		{
			name:  "the newest declared first is not due: the older one applies",
			steps: []flagdef.ScheduledStep{stepTo(base.Add(2*time.Hour), "A"), stepTo(base.Add(time.Hour), "B")},
			at:    base.Add(90 * time.Minute), want: valueNew,
		},
		{
			name:  "the same date: the last declared wins",
			steps: []flagdef.ScheduledStep{stepTo(base.Add(time.Hour), "B"), stepTo(base.Add(time.Hour), "A")},
			at:    base.Add(time.Hour), want: valueOld,
		},
		{
			name:  "a step in the past at load applies at once",
			steps: []flagdef.ScheduledStep{stepTo(base.Add(-24*time.Hour), "B")},
			at:    base, want: valueNew,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			flg := boundaryFlag()
			flg.Scheduled = &tt.steps

			value, _ := evaluateAt(flagdef.NewService(), flg, "u", "", tt.at)
			assert.Equal(t, tt.want, value)
		})
	}
}

// The experimentation window is inclusive at both ends, to the nanosecond: outside of [start, end] the flag serves
// the SDK default and the reason is DISABLED. GO Feature Flag: isExperimentationOver, internal_flag.go:285-289.
func TestInternalFlag_Value_ExperimentationBoundary(t *testing.T) {
	t.Parallel()

	start := clocktest.Instant()
	end := start.Add(time.Hour)

	tests := []struct {
		name   string
		window flagdef.ExperimentationRollout
		probes []struct {
			at     time.Time
			wantOn bool
		}
	}{
		{
			name:   "start and end",
			window: flagdef.ExperimentationRollout{Start: flagspec.UTCPtr(start), End: flagspec.UTCPtr(end)},
			probes: []struct {
				at     time.Time
				wantOn bool
			}{
				{start.Add(-time.Nanosecond), false},
				{start, true},
				{start.Add(time.Nanosecond), true},
				{end.Add(-time.Nanosecond), true},
				{end, true},
				{end.Add(time.Nanosecond), false},
			},
		},
		{
			name:   "start only",
			window: flagdef.ExperimentationRollout{Start: flagspec.UTCPtr(start)},
			probes: []struct {
				at     time.Time
				wantOn bool
			}{
				{start.Add(-time.Nanosecond), false}, {start, true}, {start.Add(1000 * time.Hour), true},
			},
		},
		{
			name:   "end only",
			window: flagdef.ExperimentationRollout{End: flagspec.UTCPtr(end)},
			probes: []struct {
				at     time.Time
				wantOn bool
			}{
				{end.Add(-1000 * time.Hour), true}, {end, true}, {end.Add(time.Nanosecond), false},
			},
		},
		{
			name:   "start equal to end is one instant",
			window: flagdef.ExperimentationRollout{Start: flagspec.UTCPtr(start), End: flagspec.UTCPtr(start)},
			probes: []struct {
				at     time.Time
				wantOn bool
			}{
				{start.Add(-time.Nanosecond), false}, {start, true}, {start.Add(time.Nanosecond), false},
			},
		},
		{
			name:   "end before start: never on",
			window: flagdef.ExperimentationRollout{Start: flagspec.UTCPtr(end), End: flagspec.UTCPtr(start)},
			probes: []struct {
				at     time.Time
				wantOn bool
			}{
				{start.Add(-time.Hour), false},
				{start, false},
				{start.Add(30 * time.Minute), false},
				{end, false},
				{end.Add(time.Hour), false},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			flg := boundaryFlag()
			flg.Experimentation = &tt.window
			svc := flagdef.NewService()

			for i, probe := range tt.probes {
				value, reason := evaluateAt(svc, flg, "u", "", probe.at)
				if probe.wantOn {
					assert.Equal(t, valueOld, value, "probe %d", i)
					assert.Equal(t, flagdef.ReasonStatic, reason, "probe %d", i)

					continue
				}

				assert.Equal(t, sdkDefault, value, "probe %d", i)
				assert.Equal(t, flagdef.ReasonDisabled, reason, "probe %d", i)
			}
		})
	}
}

// progressiveFlag moves the users of its default rule from A (old) to B (new) between the two dates.
func rampFlag(start, end time.Time) *flagdef.InternalFlag {
	flg := boundaryFlag()
	flg.DefaultRule = &flagdef.Rule{
		Name: new("ramp"),
		ProgressiveRollout: &flagdef.ProgressiveRollout{
			Initial: &flagdef.ProgressiveRolloutStep{
				Variation:  new("A"),
				Percentage: new(0.0),
				Date:       flagspec.UTCPtr(start),
			},
			End: &flagdef.ProgressiveRolloutStep{
				Variation:  new("B"),
				Percentage: new(100.0),
				Date:       flagspec.UTCPtr(end),
			},
		},
	}

	return flg
}

func countNew(svc *flagdef.Service, flg *flagdef.InternalFlag, at time.Time, users int) (int, map[int]bool) {
	set := map[int]bool{}

	for i := range users {
		value, _ := evaluateAt(svc, flg, fmt.Sprintf("user-%d", i), "", at)
		if value == valueNew {
			set[i] = true
		}
	}

	return len(set), set
}

// A progressive rollout serves the initial variation to everybody before and at its start, moves the users over to
// the end variation as time goes, and serves it to everybody at its end and after. A user that is on the end
// variation at a date is on it at every later date. GO Feature Flag: getVariationFromProgressiveRollout,
// rule.go:262-308 (the percentage is computed from whole seconds there as here).
func TestRule_ProgressiveRollout_Boundary(t *testing.T) {
	t.Parallel()

	const users = 1000

	start := clocktest.Instant()
	end := start.Add(10 * time.Hour)
	flg := rampFlag(start, end)
	svc := flagdef.NewService()

	steps := []time.Time{
		start.Add(-time.Nanosecond), start, start.Add(time.Hour), start.Add(3 * time.Hour), start.Add(5 * time.Hour),
		start.Add(7 * time.Hour), start.Add(9 * time.Hour), end.Add(-time.Second), end.Add(-time.Nanosecond), end,
		end.Add(time.Nanosecond), end.Add(24 * time.Hour),
	}

	var previous map[int]bool

	counts := make([]int, 0, len(steps))

	for _, at := range steps {
		count, now := countNew(svc, flg, at, users)
		counts = append(counts, count)

		for user := range previous {
			assert.True(t, now[user], "user %d was on the end variation and is off at %s", user, at)
		}

		previous = now
	}

	assert.Equal(t, 0, counts[0], "before the start nobody is on the end variation")
	assert.Equal(t, 0, counts[1], "at the start (0 percent) nobody is")
	assert.Positive(t, counts[4], "in the middle some are")
	assert.Less(t, counts[4], users, "in the middle not all are")
	assert.Greater(t, counts[6], counts[2], "the share grows")
	assert.Equal(t, users, counts[9], "at the end everybody is")
	assert.Equal(t, users, counts[10], "after the end everybody is")
	assert.Equal(t, users, counts[11], "long after the end everybody is")
}

// One service evaluates the same flag late, early, late again: the flag that the due steps give is memoized by their
// number, and each evaluation gets the flag of its own date.
func TestInternalFlag_Value_LateEarlyLate(t *testing.T) {
	t.Parallel()

	base := clocktest.Instant()
	flg := boundaryFlag()
	flg.Scheduled = &[]flagdef.ScheduledStep{
		{
			Date:        flagspec.UTCPtr(base.Add(time.Hour)),
			DefaultRule: &flagdef.Rule{Name: new("default"), VariationResult: new("B")},
		},
		{Date: flagspec.UTCPtr(base.Add(2 * time.Hour)), Disable: new(true)},
	}
	svc := flagdef.NewService()

	tests := []struct {
		at         time.Time
		wantValue  any
		wantReason string
	}{
		{base.Add(3 * time.Hour), sdkDefault, flagdef.ReasonDisabled},
		{base, valueOld, flagdef.ReasonStatic},
		{base.Add(3 * time.Hour), sdkDefault, flagdef.ReasonDisabled},
		{base.Add(90 * time.Minute), valueNew, flagdef.ReasonStatic},
		{base, valueOld, flagdef.ReasonStatic},
		{base.Add(90 * time.Minute), valueNew, flagdef.ReasonStatic},
	}

	for i, tt := range tests {
		value, reason := evaluateAt(svc, flg, "u", "", tt.at)
		assert.Equal(t, tt.wantValue, value, "evaluation %d", i)
		assert.Equal(t, tt.wantReason, reason, "evaluation %d", i)
	}
}

// A flag with an experimentation that ends before it starts is valid, as GO Feature Flag accepts it (it has no check of
// the window, rollout_experimentation.go:7-13 there, and serves the default value at every instant: see
// TestInternalFlag_Value_ExperimentationBoundary), and Warnings says that no instant is inside the window. Validating
// it logs nothing: the warning is reported once, with the status of the flag file, not at each reload.
func TestInternalFlag_Warnings_ExperimentationEndsBeforeItStarts(t *testing.T) {
	t.Parallel()

	start := clocktest.Instant()
	end := start.Add(-time.Hour)

	tests := []struct {
		experiment   *flagdef.ExperimentationRollout
		step         *flagdef.ExperimentationRollout
		repair       *flagdef.ExperimentationRollout
		name         string
		wantWhere    string
		wantWarnings int
	}{
		{
			name:       "a window in order",
			experiment: &flagdef.ExperimentationRollout{Start: flagspec.UTCPtr(end), End: flagspec.UTCPtr(start)},
		},
		{name: "one end only", experiment: &flagdef.ExperimentationRollout{End: flagspec.UTCPtr(end)}},
		{
			name:       "the same instant",
			experiment: &flagdef.ExperimentationRollout{Start: flagspec.UTCPtr(start), End: flagspec.UTCPtr(start)},
		},
		{
			name:         "end before start",
			experiment:   &flagdef.ExperimentationRollout{Start: flagspec.UTCPtr(start), End: flagspec.UTCPtr(end)},
			wantWarnings: 1,
			wantWhere:    "experimentation: ",
		},
		{
			name:         "a step sets a start after the end it inherits",
			experiment:   &flagdef.ExperimentationRollout{Start: flagspec.UTCPtr(end), End: flagspec.UTCPtr(start)},
			step:         &flagdef.ExperimentationRollout{Start: flagspec.UTCPtr(start.Add(time.Hour))},
			wantWarnings: 1, wantWhere: "scheduledRollout[0].experimentation: ",
		},
		{
			name:         "a step sets an end that orders the window it inherits",
			experiment:   &flagdef.ExperimentationRollout{Start: flagspec.UTCPtr(start), End: flagspec.UTCPtr(end)},
			step:         &flagdef.ExperimentationRollout{End: flagspec.UTCPtr(start.Add(time.Hour))},
			wantWarnings: 1, wantWhere: "experimentation: ",
		},
		{
			name: "two steps at one instant: the second repairs the first",
			experiment: &flagdef.ExperimentationRollout{
				Start: flagspec.UTCPtr(start),
				End:   flagspec.UTCPtr(start.Add(time.Hour)),
			},
			step:   &flagdef.ExperimentationRollout{End: flagspec.UTCPtr(end)},
			repair: &flagdef.ExperimentationRollout{End: flagspec.UTCPtr(start.Add(2 * time.Hour))},
		},
		{
			name:         "end before start in a step",
			step:         &flagdef.ExperimentationRollout{Start: flagspec.UTCPtr(start), End: flagspec.UTCPtr(end)},
			wantWarnings: 1,
			wantWhere:    "scheduledRollout[0].experimentation: ",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var logs bytes.Buffer

			svc := flagdef.NewService(flagdef.WithLogger(slog.New(slog.NewTextHandler(&logs, nil))))
			flg := boundaryFlag()
			flg.Experimentation = tt.experiment

			if tt.step != nil {
				flg.Scheduled = &[]flagdef.ScheduledStep{
					{Date: flagspec.UTCPtr(start), Experimentation: tt.step},
				}

				if tt.repair != nil {
					*flg.Scheduled = append(*flg.Scheduled,
						flagdef.ScheduledStep{Date: flagspec.UTCPtr(start), Experimentation: tt.repair})
				}
			}

			require.NoError(t, flg.IsValid(svc), "the flag is accepted")
			assert.Empty(t, logs.String(), "validation logs nothing")

			warnings := flg.Warnings()
			require.Len(t, warnings, tt.wantWarnings)

			if tt.wantWarnings > 0 {
				assert.Contains(t, warnings[0], tt.wantWhere+"the experimentation ends (")
				assert.Contains(t, warnings[0], "no instant is inside the window")
			}
		})
	}
}

// A scheduled step without a date is accepted, as GO Feature Flag accepts it: it never applies, at any date. Warnings
// says so.
func TestInternalFlag_Warnings_StepWithoutADate(t *testing.T) {
	t.Parallel()

	var logs bytes.Buffer

	svc := flagdef.NewService(flagdef.WithLogger(slog.New(slog.NewTextHandler(&logs, nil))))
	flg := boundaryFlag()
	flg.Scheduled = &[]flagdef.ScheduledStep{
		{DefaultRule: &flagdef.Rule{Name: new("default"), VariationResult: new("B")}},
	}

	require.NoError(t, flg.IsValid(svc))
	assert.Empty(t, logs.String())
	assert.Equal(t, []string{"scheduledRollout[0]: the step has no date: it never applies"}, flg.Warnings())

	for _, at := range []time.Duration{-1000 * time.Hour, 0, 1000 * time.Hour} {
		value, _ := evaluateAt(svc, flg, "u", "", clocktest.Instant().Add(at))
		assert.Equal(t, valueOld, value)
	}
}

// A progressive rollout whose end date is not after its initial date is accepted, as GO Feature Flag accepts it: the
// rule has no rollout to follow, and an evaluation of it fails. Warnings says so, with the path of the rule and no
// content of the flag.
func TestInternalFlag_Warnings_ProgressiveDates(t *testing.T) {
	t.Parallel()

	start := clocktest.Instant()
	rollout := func(initial, end *flagspec.UTCTime) *flagdef.ProgressiveRollout {
		return &flagdef.ProgressiveRollout{
			Initial: &flagdef.ProgressiveRolloutStep{Variation: new("A"), Percentage: new(0.0), Date: initial},
			End:     &flagdef.ProgressiveRolloutStep{Variation: new("B"), Percentage: new(100.0), Date: end},
		}
	}
	later := start.Add(time.Hour)

	tests := []struct {
		build        func(flg *flagdef.InternalFlag)
		name         string
		wantWarnings []string
	}{
		{name: "dates in order", build: func(flg *flagdef.InternalFlag) {
			flg.DefaultRule.ProgressiveRollout = rollout(flagspec.UTCPtr(start), flagspec.UTCPtr(later))
		}},
		{name: "a date left out is not judged", build: func(flg *flagdef.InternalFlag) {
			flg.DefaultRule.ProgressiveRollout = rollout(flagspec.UTCPtr(start), nil)
		}},
		{
			name: "default rule with reversed dates", build: func(flg *flagdef.InternalFlag) {
				flg.DefaultRule.ProgressiveRollout = rollout(flagspec.UTCPtr(later), flagspec.UTCPtr(start))
			},
			wantWarnings: []string{"defaultRule.progressiveRollout: " + reversedRollout},
		},
		{
			name: "default rule with equal dates", build: func(flg *flagdef.InternalFlag) {
				flg.DefaultRule.ProgressiveRollout = rollout(flagspec.UTCPtr(start), flagspec.UTCPtr(start))
			},
			wantWarnings: []string{"defaultRule.progressiveRollout: " + reversedRollout},
		},
		{
			name: "targeting rule with reversed dates", build: func(flg *flagdef.InternalFlag) {
				flg.Rules = &[]flagdef.Rule{
					{
						Name:               new(vipRule),
						Query:              new(`tier eq "vip"`),
						ProgressiveRollout: rollout(flagspec.UTCPtr(later), flagspec.UTCPtr(start)),
					},
				}
			},
			wantWarnings: []string{"targeting[0].progressiveRollout: " + reversedRollout},
		},
		{
			name: "rule of a scheduled step with reversed dates", build: func(flg *flagdef.InternalFlag) {
				flg.Scheduled = &[]flagdef.ScheduledStep{
					{
						Date: flagspec.UTCPtr(start),
						DefaultRule: &flagdef.Rule{
							ProgressiveRollout: rollout(flagspec.UTCPtr(later), flagspec.UTCPtr(start)),
						},
					},
				}
			},
			wantWarnings: []string{"scheduledRollout[0].defaultRule.progressiveRollout: " + reversedRollout},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var logs bytes.Buffer

			svc := flagdef.NewService(flagdef.WithLogger(slog.New(slog.NewTextHandler(&logs, nil))))
			flg := boundaryFlag()
			tt.build(flg)

			require.NoError(t, flg.IsValid(svc), "the flag is accepted")
			assert.Empty(t, logs.String(), "validation logs nothing")
			assert.Equal(t, tt.wantWarnings, flg.Warnings())
		})
	}
}

const reversedRollout = "the end date is not after the initial date: " +
	"the rule has no rollout to follow and its evaluation fails"
