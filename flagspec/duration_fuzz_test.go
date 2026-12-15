package flagspec_test

import (
	"math"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"github.com/blackbirdworks/semaphore/flagspec"
)

// durationSeeds are real durations of the fixtures and the hostile shapes of the issue.
func durationSeeds() []string {
	return []string{
		"30s",
		"1m30s",
		"5m",
		"2s",
		"1h",
		"500ms",
		"1.5s",
		"+1s",
		".5s",
		"1us",
		"1µs",
		"1μs",
		"1ns",
		"30s1m",
		"1h1h",
		"0s",
		"0",
		"",
		"-1s",
		"1e309h",
		"1e3s",
		"9223372036854775807ns",
		"9223372036854775808ns",
		"-9223372036854775808ns",
		"2562047h47m16.854775807s",
		"2562047h47m16.854775808s",
		" 1s",
		"1s ",
		"\t1s",
		"١s",
		"1s\x00",
		"1 s",
		"1d",
		"NaN",
		"Inf",
		"0.0001ns",
		strings.Repeat("9", 400) + "s",
		strings.Repeat("1s", 200),
	}
}

// scalar is a YAML string scalar of text: the node that a flag file holds for a quoted duration.
func scalar(text string) *yaml.Node {
	return &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: text}
}

// withoutLookahead is the pattern of a duration as the regexp library reads it: the lookahead that asks for a non-zero
// digit is a check of its own.
func withoutLookahead() *regexp.Regexp {
	return regexp.MustCompile(strings.Replace(flagspec.DurationPattern, "(?=.*[1-9])", "", 1))
}

func TestDuration_hostileText(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		text    string
		want    time.Duration
		wantErr bool
	}{
		{name: "mixed units, large first", text: "1m30s", want: 90 * time.Second},
		{name: "mixed units, small first", text: "30s1m", want: 90 * time.Second},
		{name: "repeated unit", text: "1h1h", want: 2 * time.Hour},
		{name: "largest duration", text: "9223372036854775807ns", want: time.Duration(math.MaxInt64)},
		{name: "one past the largest", text: "9223372036854775808ns", wantErr: true},
		{name: "smallest duration", text: "-9223372036854775808ns", wantErr: true},
		{name: "huge exponent", text: "1e309h", wantErr: true},
		{name: "four hundred digits", text: strings.Repeat("9", 400) + "s", wantErr: true},
		{name: "leading space", text: " 1s", wantErr: true},
		{name: "trailing space", text: "1s ", wantErr: true},
		{name: "unicode digit", text: "١s", wantErr: true},
		{name: "zero", text: "0s", wantErr: true},
		{name: "rounds to zero", text: "0.0001ns", wantErr: true},
		{name: "negative", text: "-1s", wantErr: true},
		{name: "nothing", text: "", wantErr: true},
		{name: "no unit", text: "30", wantErr: true},
		{name: "plus sign", text: "+1s", want: time.Second},
		{name: "micro sign", text: "1µs", want: time.Microsecond},
		{name: "greek mu", text: "1μs", want: time.Microsecond},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var got flagspec.Duration

			err := got.UnmarshalYAML(scalar(tt.text))
			if tt.wantErr {
				require.ErrorIs(t, err, flagspec.ErrInvalidDuration)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.want, got.Std())
		})
	}
}

// TestDuration_notAString: a number or a mapping is not a duration, whatever its value.
func TestDuration_notAString(t *testing.T) {
	t.Parallel()

	for _, doc := range []string{"30", "30.5", "true", "[1s]", "{a: 1s}"} {
		var got struct {
			D flagspec.Duration `yaml:"d"`
		}

		err := yaml.Unmarshal([]byte("d: "+doc), &got)
		require.Error(t, err, doc)
	}
}

// FuzzDuration: a duration is what the standard library reads, above zero; what is read is written and read again to
// the same value; and what is read is a text that the published JSON schema pattern accepts (a flag file that the
// reader takes must not fail the schema).
func FuzzDuration(f *testing.F) {
	for _, seed := range durationSeeds() {
		f.Add(seed)
	}

	pattern := withoutLookahead()

	f.Fuzz(func(t *testing.T, text string) {
		var got flagspec.Duration

		err := got.UnmarshalYAML(scalar(text))

		std, stdErr := time.ParseDuration(text)
		if stdErr != nil || std <= 0 {
			require.ErrorIs(t, err, flagspec.ErrInvalidDuration)

			return
		}

		require.NoError(t, err)
		assert.Equal(t, std, got.Std())

		out, err := got.MarshalText()
		require.NoError(t, err)

		var again flagspec.Duration

		require.NoError(t, again.UnmarshalYAML(scalar(string(out))))
		assert.Equal(t, got, again)

		assert.True(t, pattern.MatchString(text), "the schema pattern refuses what the reader takes: %q", text)
		assert.True(t, strings.ContainsAny(text, "123456789"), "a duration with no non-zero digit: %q", text)
	})
}
