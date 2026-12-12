package flagruntime_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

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
