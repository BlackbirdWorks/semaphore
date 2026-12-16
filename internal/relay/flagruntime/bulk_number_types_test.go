package flagruntime_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
)

// A whole number that a flag file decodes to another Go type than int (TOML reads int64, YAML reads a value above
// the range of int64 as uint64) is answered by a bulk evaluation as the single evaluation answers it, never as a
// TYPE_MISMATCH.
func TestEvaluator_BulkAnswersEveryNumberTypeOfAFlagFile(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantValue any
		name      string
		format    string
		text      string
	}{
		{
			name:      "toml integer",
			format:    flagspec.FormatTOML,
			text:      "[t]\n[t.variations]\na = 5\nb = 2\n[t.defaultRule]\nvariation = \"a\"\n",
			wantValue: int64(5),
		},
		{
			name:      "yaml integer above int64",
			format:    flagspec.FormatYAML,
			text:      "t:\n  variations: {a: 18446744073709551615, b: 1}\n  defaultRule: {variation: a}\n",
			wantValue: uint64(18446744073709551615),
		},
		{
			name:      "yaml integer",
			format:    flagspec.FormatYAML,
			text:      "t:\n  variations: {a: 5, b: 2}\n  defaultRule: {variation: a}\n",
			wantValue: 5,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			set := treeBuild(t, tt.format, tt.text).Runtime.FlagSets[treeSetName]
			eval := flagruntime.NewEvaluator(newService(t), nil)
			evalCtx := ffcontext.NewEvaluationContext("u")

			single, err := eval.RawVariation(t.Context(), set, "t", evalCtx, nil)
			require.NoError(t, err)

			all := eval.AllFlagsState(t.Context(), set, evalCtx)
			bulk := all.GetFlags()["t"]
			require.NotNil(t, bulk)

			assert.Equal(t, tt.wantValue, single.Value)
			assert.Equal(t, tt.wantValue, bulk.Value)
			assert.Empty(t, bulk.ErrorCode)
			assert.Equal(t, single.Reason, bulk.Reason)
		})
	}
}
