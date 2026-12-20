package bootstrap_test

import (
	"regexp"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
)

// delaySpelling is the text form the schema promises for a duration (the pattern of the generated schema, without the
// lookahead that Go regular expressions lack).
var delaySpelling = regexp.MustCompile(`^\+?((\d+(\.\d*)?|\.\d+)(ns|us|[µμ]s|ms|s|m|h))+$`)

const tagString = "!!str"

const durationSection = "version: 2\n"

// FuzzDurationText holds the readers of a duration of the bootstrap file (a positive Duration, a Delay that may be
// zero, a Retention that may be zero) and the two shutdown variables to: no panic; a text that is accepted gives a
// value of the sign the type promises (above zero, or not below zero) whose text form reads back to the same value;
// a text that is accepted is a spelling of the schema or a plain zero; and the shutdown variables never give a value
// past ten minutes, or a negative one, to a loaded configuration.
func FuzzDurationText(f *testing.F) {
	for _, seed := range []string{
		"1s", "60s", "1m30s", "0s", "0", "-0s", "-0", "+0s", "+5s", "-5s", "5", "", " ", " 5s", "5s ", "5 s",
		"9223372036854775807ns", "9223372036854775808ns", "2562047h47m16.854775807s", "2562047h47m16.854775808s",
		"1e100h", "1e3s", ".5s", "5.s", ".s", "1.5h", "100ms", "1us", "1µs", "1μs", "1ns", "1d", "1w",
		"５s", "5s", "1h1h1h", "999999999999999999h", "10m", "10m0.000000001s", "\x00", "5s\n",
		"0.0000000001s", "00000000000000000005s", "inf", "NaN", "-", "+", "s", "1m-1s",
	} {
		f.Add(seed)
	}

	f.Fuzz(func(t *testing.T, text string) {
		node := &yaml.Node{Kind: yaml.ScalarNode, Tag: tagString, Value: text}

		var (
			positive bootstrap.Duration
			delay    bootstrap.Delay
			retained bootstrap.Retention
		)

		errPositive := node.Decode(&positive)
		errDelay := node.Decode(&delay)
		errRetained := node.Decode(&retained)

		if errPositive == nil {
			assert.Positive(t, time.Duration(positive), "a Duration is zero or negative: %q", text)
			assert.Equal(t, positive, rereadDuration(t, positive.String()), "Duration %q does not read back", text)
			require.NoError(t, errDelay, "a Duration text that a Delay refuses: %q", text)
			require.NoError(t, errRetained, "a Duration text that a Retention refuses: %q", text)
			assert.Equal(t, time.Duration(positive), time.Duration(delay))
			assert.Equal(t, time.Duration(positive), time.Duration(retained))
			assert.True(
				t,
				delaySpelling.MatchString(text),
				"a Duration is accepted that is no schema spelling: %q",
				text,
			)
		}

		if errDelay == nil {
			assert.GreaterOrEqual(t, time.Duration(delay), time.Duration(0), "a Delay is negative: %q", text)

			if time.Duration(delay) > 0 {
				require.NoError(t, errPositive, "a Delay above zero that a Duration refuses: %q", text)
			}

			var back bootstrap.Delay

			require.NoError(t, (&yaml.Node{Kind: yaml.ScalarNode, Tag: tagString, Value: delay.String()}).Decode(&back))
			assert.Equal(t, delay, back, "Delay %q does not read back", text)
		}

		if errRetained == nil {
			assert.GreaterOrEqual(t, time.Duration(retained), time.Duration(0), "a Retention is negative: %q", text)
		}

		if errDelay == nil && time.Duration(delay) > 0 {
			assert.True(t, delaySpelling.MatchString(text), "a Delay is accepted that is no schema spelling: %q", text)
		}

		env := map[string]string{bootstrap.EnvShutdownDrainDelay: text, bootstrap.EnvShutdownTimeout: text}
		opts := bootstrap.LoadOptions{
			LookupEnv:          envMap(env).lookup,
			ReadFile:           nil,
			AllowInlineSecrets: false,
			SkipRelayChecks:    false,
		}

		cfg, err := bootstrap.Parse([]byte(durationSection), nil, opts)
		if err != nil {
			return
		}

		if drain := cfg.Server.Shutdown.DrainDelay; drain != nil {
			assert.GreaterOrEqual(t, time.Duration(*drain), time.Duration(0))
			assert.LessOrEqual(t, time.Duration(*drain), bootstrap.MaxShutdownDuration, "drain delay %q", text)
		}

		if timeout := cfg.Server.Shutdown.Timeout; timeout != nil {
			assert.Positive(t, time.Duration(*timeout))
			assert.LessOrEqual(t, time.Duration(*timeout), bootstrap.MaxShutdownDuration, "timeout %q", text)
		}
	})
}

func rereadDuration(t *testing.T, text string) bootstrap.Duration {
	t.Helper()

	var back bootstrap.Duration

	require.NoError(t, (&yaml.Node{Kind: yaml.ScalarNode, Tag: tagString, Value: text}).Decode(&back))

	return back
}
