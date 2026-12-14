package flagruntime_test

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/modules/core/dto"
)

// TestBuilder_Build_NamesTheFlagsOfADecodeError reads bad flag files through the builder, the way the relay does, and
// checks the reason of the flags object: the same text as the decoder of the CLI gives, with the flags in the order of
// the file, and no flag named for a failure that no flag owns.
func TestBuilder_Build_NamesTheFlagsOfADecodeError(t *testing.T) {
	t.Parallel()

	const (
		head   = "runtime: decode: decoding the flags: yaml: unmarshal errors:\n"
		seqStr = "cannot unmarshal !!seq into string"
	)

	tests := []struct {
		name       string
		content    string
		wantReason string
	}{
		{
			name:    "two bad flags are named in the order of the file, not by name",
			content: "zeta:\n  version: [1]\nalpha:\n  version: [2]\n",
			wantReason: head + "  flag \"zeta\": line 2: " + seqStr + "\n" +
				"  flag \"alpha\": line 4: " + seqStr,
		},
		{
			name:       "a repeated key names no flag",
			content:    "a:\n  version: \"1\"\na:\n  version: \"2\"\nb:\n  version: [1]\n",
			wantReason: head + "  line 3: mapping key \"a\" already defined at line 1",
		},
		{
			name:       "one bad flag among good ones",
			content:    treeFlag("a", 1, "") + "b:\n  version: [1]\n" + treeFlag("c", 3, ""),
			wantReason: head + "  flag \"b\": line 8: " + seqStr,
		},
		{
			name:       "a top-level merge key names no flag",
			content:    "x: &b\n  a:\n    version: [1]\n<<: *b\n",
			wantReason: head + "  line 3: " + seqStr,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			reason := answerOf(t, treeBuild(t, "yaml", tt.content)).status.Reason
			assert.Equal(t, tt.wantReason, reason)

			// the CLI path gives the same text
			_, err := dto.ConvertToFlagStruct([]byte(tt.content), "yaml")
			require.Error(t, err)
			assert.Equal(t, "runtime: decode: "+err.Error(), reason)

			// the same bytes read again give the same text, which is what the log of a bad file deduplicates by
			again := answerOf(t, treeBuild(t, "yaml", tt.content, tt.content)).status.Reason
			assert.Equal(t, reason, again)
		})
	}
}

// TestBuilder_Build_Dates reads flag files with dates through the builder, the way the relay does. A zone-less
// date-time in YAML, quoted or not, refuses the file and names its flag: that pins what the code does today, which is
// not the owner's rule (a date without a zone is UTC, as TOML reads it), so those rows change with the fix. An
// unquoted date with a space is UTC, and a progressive rollout whose end is not after its start is accepted as GO
// Feature Flag accepts it, with a warning that names the flag.
func TestBuilder_Build_Dates(t *testing.T) {
	t.Parallel()

	const (
		scheduled = "f:\n  variations: {a: 1, b: 2}\n  defaultRule: {variation: a}\n  scheduledRollout:\n    - date: %s\n" +
			"      defaultRule: {variation: b}\n"
		progressive = "f:\n  variations: {a: 1, b: 2}\n  defaultRule:\n    progressiveRollout:\n" +
			"      initial: {variation: a, percentage: 0, date: 2030-01-02T00:00:00Z}\n" +
			"      end: {variation: b, percentage: 100, date: %s}\n"
		zoneLess = "runtime: decode: decoding the flags: flag \"f\": parsing time \"2030-01-01T12:00:00\" as " +
			"\"2006-01-02T15:04:05Z07:00\": cannot parse \"\" as \"Z07:00\""
	)

	tests := []struct {
		name         string
		content      string
		wantState    flagruntime.ObjectState
		wantReason   string
		wantWarnings []flagruntime.FlagWarning
	}{
		{
			name:       "a quoted zone-less date is refused and names the flag",
			content:    fmt.Sprintf(scheduled, `"2030-01-01T12:00:00"`),
			wantState:  flagruntime.ObjectInvalid,
			wantReason: zoneLess,
		},
		{
			name:       "an unquoted zone-less date-time is refused and names the flag",
			content:    fmt.Sprintf(scheduled, "2030-01-01T12:00:00"),
			wantState:  flagruntime.ObjectInvalid,
			wantReason: zoneLess,
		},
		{
			name:      "an unquoted date with a space is UTC",
			content:   fmt.Sprintf(scheduled, "2030-01-01 12:00:00"),
			wantState: flagruntime.ObjectOK,
		},
		{
			name:      "a progressive end before its start is accepted with a warning that names the flag",
			content:   fmt.Sprintf(progressive, "2030-01-01T00:00:00Z"),
			wantState: flagruntime.ObjectOK,
			wantWarnings: []flagruntime.FlagWarning{{
				Flag: "f",
				Reason: "defaultRule.progressiveRollout: the end date is not after the initial date: " +
					"the rule has no rollout to follow and its evaluation fails",
			}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got := answerOf(t, treeBuild(t, "yaml", tt.content)).status
			assert.Equal(t, tt.wantState, got.State)
			assert.Equal(t, tt.wantReason, got.Reason)
			assert.Equal(t, tt.wantWarnings, got.Warnings)
		})
	}
}
