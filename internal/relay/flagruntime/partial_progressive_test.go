package flagruntime_test

import (
	"bytes"
	jsonv2 "encoding/json/v2"
	"fmt"
	"testing"
	"time"

	"github.com/pelletier/go-toml/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/flagspec/flagcheck"
	"github.com/blackbirdworks/semaphore/flagspec/flagfile"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

const reversedWarning = "scheduledRollout[0].defaultRule.progressiveRollout: the end date is not after the initial date"

const (
	keyVariation   = "variation"
	keyInitial     = "initial"
	keyEnd         = "end"
	keyVersion     = "version"
	keyPercentage  = "percentage"
	keyRollout     = "progressiveRollout"
	keyVariations  = "variations"
	keyDefaultRule = "defaultRule"
	keyDate        = "date"
)

// progressiveDoc is a flag file with one flag "f": its default rule is the rollout from a to b (10 to 100 percent,
// 10:00 to 14:00 UTC) or, without it, plain a; its one step is due at 12:00 UTC.
func progressiveDoc(withRollout bool, steps ...map[string]any) map[string]any {
	day := partialDay

	rule := map[string]any{keyVariation: "a"}
	if withRollout {
		rule = map[string]any{keyRollout: map[string]any{
			keyInitial: map[string]any{keyVariation: "a", keyPercentage: 10, keyDate: day(10)},
			keyEnd:     map[string]any{keyVariation: "b", keyPercentage: 100, keyDate: day(14)},
		}}
	}

	for _, step := range steps {
		if _, ok := step[keyDate]; !ok {
			step[keyDate] = day(12)
		}
	}

	stepList := make([]any, 0, len(steps))
	for _, step := range steps {
		stepList = append(stepList, step)
	}

	return map[string]any{"f": map[string]any{
		keyVariations:      map[string]any{"a": 1, "b": 2},
		keyDefaultRule:     rule,
		"scheduledRollout": stepList,
	}}
}

func partialDay(hour int) time.Time { return time.Date(2030, time.January, 1, hour, 0, 0, 0, time.UTC) }

func dueAt(hour int, step map[string]any) map[string]any {
	step[keyDate] = partialDay(hour)

	return step
}

func rolloutStep(parts map[string]any) map[string]any {
	return map[string]any{keyDefaultRule: map[string]any{keyRollout: parts}}
}

func encodeAs(t *testing.T, format string, doc map[string]any) string {
	t.Helper()

	var (
		out []byte
		err error
	)

	switch format {
	case flagspec.FormatJSON:
		out, err = jsonv2.Marshal(doc, jsonkit.Wire())
	case flagspec.FormatYAML:
		out, err = yaml.Marshal(doc)
	default:
		var buf bytes.Buffer

		err = toml.NewEncoder(&buf).Encode(doc)
		out = buf.Bytes()
	}

	require.NoError(t, err)

	return string(out)
}

// servedByTheGate reports whether the checks that the relay and the validate route run on a flag file (the engine's
// validation of the flags, the check of the merged steps and the strict read of YAML and JSON) accept the text.
func servedByTheGate(t *testing.T, text, format string) bool {
	t.Helper()

	flags, err := flagfile.ParseConfig([]byte(text), format)
	require.NoError(t, err)

	return len(flagfile.ValidateFlags(flags)) == 0 &&
		flagfile.ServingProblem([]byte(text), format) == nil &&
		flagcheck.Check([]byte(text), format) == nil
}

// A scheduled step that brings one half of a progressive rollout merges into the rollout of the rule, and the flag
// file loads or is refused the same way in JSON, YAML and TOML. What a step leaves behind must be a complete rollout.
func TestBuilder_Build_PartialProgressiveStepIsTheSameInEveryFormat(t *testing.T) {
	t.Parallel()

	tests := []struct {
		step        map[string]any
		name        string
		wantWarning string
		more        []map[string]any
		wantBefore  float64
		wantAfter   float64
		withRollout bool
		wantLoaded  bool
	}{
		{
			name: "only initial", withRollout: true, wantLoaded: true, wantBefore: 0.325, wantAfter: 0.875,
			step: rolloutStep(map[string]any{keyInitial: map[string]any{keyPercentage: 50}}),
		},
		{
			name: "only end", withRollout: true, wantLoaded: true, wantBefore: 0.325, wantAfter: 0.475,
			step: rolloutStep(map[string]any{keyEnd: map[string]any{keyPercentage: 60}}),
		},
		{
			name: "both", withRollout: true, wantLoaded: true, wantBefore: 0.325, wantAfter: 0.5,
			step: rolloutStep(map[string]any{
				keyInitial: map[string]any{keyPercentage: 20},
				keyEnd:     map[string]any{keyPercentage: 60},
			}),
		},
		{
			name: "neither", withRollout: true, wantLoaded: true, wantBefore: 0.325, wantAfter: 0.775,
			step: map[string]any{keyVersion: "2"},
		},
		{
			name: "merge gives a reversed window", withRollout: true, wantLoaded: false,
			step: rolloutStep(map[string]any{keyEnd: map[string]any{keyPercentage: 5}}),
		},
		{
			name: "merge leaves an incomplete rollout", withRollout: false, wantLoaded: false,
			step: rolloutStep(map[string]any{keyInitial: map[string]any{keyVariation: "a", keyPercentage: 0}}),
		},
		{
			name: "empty block with a rollout in the rule", withRollout: true, wantLoaded: true,
			wantBefore: 0.325, wantAfter: 0.775, step: rolloutStep(map[string]any{}),
		},
		{
			name: "empty block without a rollout in the rule", withRollout: false, wantLoaded: false,
			step: rolloutStep(map[string]any{}),
		},
		{
			name: "half without a date", withRollout: false, wantLoaded: false,
			step: rolloutStep(map[string]any{
				keyInitial: map[string]any{keyVariation: "a", keyPercentage: 10, keyDate: partialDay(10)},
				keyEnd:     map[string]any{keyVariation: "b", keyPercentage: 100},
			}),
		},
		{
			name: "percentage without a variation in the rule", withRollout: false, wantLoaded: false,
			step: rolloutStep(map[string]any{
				keyInitial: map[string]any{keyPercentage: 10, keyDate: partialDay(10)},
				keyEnd:     map[string]any{keyVariation: "b", keyPercentage: 100, keyDate: partialDay(14)},
			}),
		},
		{
			name: "undeclared variation", withRollout: true, wantLoaded: false,
			step: rolloutStep(map[string]any{keyEnd: map[string]any{keyVariation: "zzz"}}),
		},
		{
			name: "negative percentage", withRollout: true, wantLoaded: false,
			step: rolloutStep(map[string]any{keyInitial: map[string]any{keyPercentage: -5}}),
		},
		{
			// Between 11:00 and 12:00 the rule would hold a start and no end: the relay would have had to serve an
			// error to every evaluation of the rule for an hour, so the file is refused.
			name: "first step leaves an incomplete rollout", withRollout: false, wantLoaded: false,
			step: dueAt(11, rolloutStep(map[string]any{
				keyInitial: map[string]any{keyVariation: "a", keyPercentage: 10, keyDate: partialDay(10)},
			})),
			more: []map[string]any{rolloutStep(map[string]any{
				keyEnd: map[string]any{keyVariation: "b", keyPercentage: 100, keyDate: partialDay(14)},
			})},
		},
		{
			name: "two steps on one date bring one half each", withRollout: false, wantLoaded: true,
			wantBefore: 0, wantAfter: 0.775,
			step: rolloutStep(map[string]any{
				keyInitial: map[string]any{keyVariation: "a", keyPercentage: 10, keyDate: partialDay(10)},
			}),
			more: []map[string]any{rolloutStep(map[string]any{
				keyEnd: map[string]any{keyVariation: "b", keyPercentage: 100, keyDate: partialDay(14)},
			})},
		},
		{
			name: "steps out of order", withRollout: true, wantLoaded: true, wantBefore: 0.4, wantAfter: 0.5,
			step: rolloutStep(map[string]any{keyEnd: map[string]any{keyPercentage: 60}}),
			more: []map[string]any{
				dueAt(10, rolloutStep(map[string]any{keyInitial: map[string]any{keyPercentage: 20}})),
			},
		},
		{
			// The rule loads and warns, as a rule that holds reversed dates without any step does; the evaluation
			// of the rule fails from the step on, so no user is served b.
			name: "merge gives reversed dates", withRollout: true, wantLoaded: true,
			wantBefore: 0.325, wantAfter: 0,
			wantWarning: reversedWarning,
			step:        rolloutStep(map[string]any{keyEnd: map[string]any{keyDate: partialDay(9)}}),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			doc := progressiveDoc(tt.withRollout, append([]map[string]any{tt.step}, tt.more...)...)

			var served map[string]string

			for _, format := range []string{flagspec.FormatJSON, flagspec.FormatYAML, flagspec.FormatTOML} {
				text := encodeAs(t, format, doc)
				require.Equal(t, tt.wantLoaded, servedByTheGate(t, text, format), format)

				if !tt.wantLoaded {
					continue
				}

				built := treeBuild(t, format, text)
				answers, shareBefore, shareAfter := answersOf(t, built)

				assertWarning(t, built, tt.wantWarning, format)

				assert.InDelta(t, tt.wantBefore, shareBefore, 0.08, format)
				assert.InDelta(t, tt.wantAfter, shareAfter, 0.08, format)

				if served == nil {
					served = answers

					continue
				}

				assert.Equal(t, served, answers, format)
			}
		})
	}
}

// progressiveRule is a targeting rule (or, with name "", the default rule) with a rollout from initial to end hour.
func progressiveRule(name string, initialHour, endHour int) map[string]any {
	rule := map[string]any{keyRollout: map[string]any{
		keyInitial: map[string]any{keyVariation: "a", keyPercentage: 10, keyDate: partialDay(initialHour)},
		keyEnd:     map[string]any{keyVariation: "b", keyPercentage: 100, keyDate: partialDay(endHour)},
	}}

	if name != "" {
		rule["name"] = name
		rule["query"] = `key eq "x"`
	}

	return rule
}

func defaultStep(hour int, rollout map[string]any) map[string]any {
	return map[string]any{keyDate: partialDay(hour), keyDefaultRule: map[string]any{keyRollout: rollout}}
}

func targetingStep(hour int, name string, rollout map[string]any) map[string]any {
	return map[string]any{
		keyDate:     partialDay(hour),
		"targeting": []any{map[string]any{"name": name, keyRollout: rollout}},
	}
}

// A merged rollout whose end date is not after its initial date loads with a warning: one for each rule and cause,
// that names the step that makes the dates reversed, and none for a rule that a later step does not name or for a
// reversed rule whose dates a step leaves as they are.
func TestBuilder_Build_ReversedMergedRolloutWarnsOncePerRule(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		wantWarning string
		defaultRule map[string]any
		targeting   []any
		steps       []any
	}{
		{
			name:        "reversed at step 0, then step 1 on another rule",
			defaultRule: map[string]any{keyVariation: "a"},
			targeting:   []any{progressiveRule("A", 10, 14), progressiveRule("B", 10, 14)},
			steps: []any{
				targetingStep(12, "A", map[string]any{keyEnd: map[string]any{keyDate: partialDay(10)}}),
				targetingStep(14, "B", map[string]any{keyEnd: map[string]any{keyPercentage: 50}}),
			},
			wantWarning: "scheduledRollout[0].targeting[0].progressiveRollout: the end date is not after the initial date",
		},
		{
			name:        "reversed base rule, step names it without touching the dates",
			defaultRule: progressiveRule("", 14, 10),
			steps:       []any{defaultStep(12, map[string]any{keyEnd: map[string]any{keyPercentage: 90}})},
			wantWarning: "defaultRule.progressiveRollout: the end date is not after the initial date",
		},
		{
			name:        "step repairs a reversed base rule",
			defaultRule: progressiveRule("", 14, 10),
			steps:       []any{defaultStep(12, map[string]any{keyEnd: map[string]any{keyDate: partialDay(16)}})},
			wantWarning: "defaultRule.progressiveRollout: the end date is not after the initial date",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			flag := map[string]any{
				keyVariations:      map[string]any{"a": 1, "b": 2},
				keyDefaultRule:     tt.defaultRule,
				"scheduledRollout": tt.steps,
			}
			if tt.targeting != nil {
				flag["targeting"] = tt.targeting
			}

			doc := map[string]any{"f": flag}

			for _, format := range []string{flagspec.FormatJSON, flagspec.FormatYAML, flagspec.FormatTOML} {
				text := encodeAs(t, format, doc)
				require.True(t, servedByTheGate(t, text, format), format)

				assertWarning(t, treeBuild(t, format, text), tt.wantWarning, format)
			}
		})
	}
}

// assertWarning checks that the flags object carries no warning (want is empty) or exactly one that starts as want.
func assertWarning(t *testing.T, built *flagruntime.Built, want, format string) {
	t.Helper()

	warnings := built.Runtime.Status.Objects[treeFlagsName].Warnings
	if want == "" {
		assert.Empty(t, warnings, format)

		return
	}

	require.Len(t, warnings, 1, format)
	assert.Contains(t, warnings[0].Reason, want, format)
}

// answersOf is the variant of 400 users before (11:00 UTC) and after (13:00 UTC) the step, and the share served b at
// each of the two instants.
func answersOf(t *testing.T, built *flagruntime.Built) (map[string]string, float64, float64) {
	t.Helper()

	const users = 400

	before := time.Date(2030, time.January, 1, 11, 0, 0, 0, time.UTC)
	answers := map[string]string{}
	shares := map[string]float64{}

	for user := range users {
		key := fmt.Sprintf("user-%d", user)

		for name, instant := range map[string]time.Time{"before": before, "after": before.Add(2 * time.Hour)} {
			variant := variantAt(t, built, key, instant)
			answers[name+key] = variant

			if variant == "b" {
				shares[name] += 1.0 / users
			}
		}
	}

	return answers, shares["before"], shares["after"]
}
