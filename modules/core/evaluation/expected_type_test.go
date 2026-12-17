package evaluation_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/evaluation"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
)

func numberFlag(v float64) *flagdef.InternalFlag {
	return &flagdef.InternalFlag{
		Variations:  &map[string]*any{"on": new(any(v))},
		DefaultRule: &flagdef.Rule{VariationResult: new("on")},
	}
}

// The expected type given by JSONVariationDetails ("bool") and the one of the other object entry point
// ("map[string]interface{}") gave the same answer: only "int" ever changed an evaluation.
func TestEvaluate_ExpectedTypeOnlyChangesInt(t *testing.T) {
	t.Parallel()

	flagCtx := flagdef.Context{Service: flagdef.NewService()}
	evalCtx := ffcontext.NewEvaluationContext("user")

	t.Run("object of a number is a type mismatch", func(t *testing.T) {
		t.Parallel()

		got, err := evaluation.Evaluate[map[string]any](numberFlag(1.5), "f", evalCtx, flagCtx, map[string]any{"d": 1})
		require.Error(t, err)
		assert.Equal(t, flagdef.ErrorCodeTypeMismatch, got.ErrorCode)
		assert.Equal(t, map[string]any{"d": 1}, got.Value)
	})

	t.Run("int takes the number", func(t *testing.T) {
		t.Parallel()

		got, err := evaluation.Evaluate[int](numberFlag(7.9), "f", evalCtx, flagCtx, 0)
		require.NoError(t, err)
		assert.Equal(t, 7, got.Value)
	})

	t.Run("untyped keeps the float even with an int default", func(t *testing.T) {
		t.Parallel()

		got, err := evaluation.Evaluate[any](numberFlag(1.5), "f", evalCtx, flagCtx, 5)
		require.NoError(t, err)
		assert.InDelta(t, 1.5, got.Value, 0)
	})
}
