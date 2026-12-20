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

const (
	keyVariation  = "variation"
	keyInitial    = "initial"
	keyEnd        = "end"
	keyVersion    = "version"
	keyPercentage = "percentage"
)

// progressiveDoc is a flag file with one flag "f": its default rule is the rollout from a to b (10 to 100 percent,
// 10:00 to 14:00 UTC) or, without it, plain a; its one step is due at 12:00 UTC.
func progressiveDoc(withRollout bool, step map[string]any) map[string]any {
	day := func(hour int) time.Time { return time.Date(2030, time.January, 1, hour, 0, 0, 0, time.UTC) }

	rule := map[string]any{keyVariation: "a"}
	if withRollout {
		rule = map[string]any{"progressiveRollout": map[string]any{
			keyInitial: map[string]any{keyVariation: "a", keyPercentage: 10, "date": day(10)},
			keyEnd:     map[string]any{keyVariation: "b", keyPercentage: 100, "date": day(14)},
		}}
	}

	step["date"] = day(12)

	return map[string]any{"f": map[string]any{
		"variations":       map[string]any{"a": 1, "b": 2},
		"defaultRule":      rule,
		"scheduledRollout": []any{step},
	}}
}

func rolloutStep(parts map[string]any) map[string]any {
	return map[string]any{"defaultRule": map[string]any{"progressiveRollout": parts}}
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
		step map[string]any
		name string
		// wantBefore and wantAfter are the share of users served b at 11:00 and at 13:00 UTC.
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
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			doc := progressiveDoc(tt.withRollout, tt.step)

			var served map[string]string

			for _, format := range []string{flagspec.FormatJSON, flagspec.FormatYAML, flagspec.FormatTOML} {
				text := encodeAs(t, format, doc)
				require.Equal(t, tt.wantLoaded, servedByTheGate(t, text, format), format)

				if !tt.wantLoaded {
					continue
				}

				answers, shareBefore, shareAfter := answersOf(t, treeBuild(t, format, text))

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
