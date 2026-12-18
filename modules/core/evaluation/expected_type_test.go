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

	t.Run("int of a number no int holds is a type mismatch with the default", func(t *testing.T) {
		t.Parallel()

		got, err := evaluation.Evaluate[int](numberFlag(1e30), "f", evalCtx, flagCtx, 42)
		require.Error(t, err)
		assert.Equal(t, 42, got.Value)
		assert.Equal(t, flagdef.ErrorCodeTypeMismatch, got.ErrorCode)
		assert.Equal(t, flagdef.ReasonError, got.Reason)
	})

	t.Run("untyped keeps the float even with an int default", func(t *testing.T) {
		t.Parallel()

		got, err := evaluation.Evaluate[any](numberFlag(1.5), "f", evalCtx, flagCtx, 5)
		require.NoError(t, err)
		assert.InDelta(t, 1.5, got.Value, 0)
	})
}

// A number reads as an int or a float64 whatever integer or float type the flag file gave it (TOML gives int64, YAML
// int and float64, JSON float64).
func TestEvaluate_NumberKinds(t *testing.T) {
	t.Parallel()

	flagCtx := flagdef.Context{Service: flagdef.NewService()}
	evalCtx := ffcontext.NewEvaluationContext("user")

	flag := func(v any) *flagdef.InternalFlag {
		return &flagdef.InternalFlag{
			Variations:  &map[string]*any{"on": &v},
			DefaultRule: &flagdef.Rule{VariationResult: new("on")},
		}
	}

	tests := []struct {
		value     any
		name      string
		wantFloat float64
		wantInt   int
	}{
		{name: "int", value: 7, wantInt: 7, wantFloat: 7},
		{name: "int64", value: int64(7), wantInt: 7, wantFloat: 7},
		{name: "int32", value: int32(7), wantInt: 7, wantFloat: 7},
		{name: "uint64", value: uint64(7), wantInt: 7, wantFloat: 7},
		{name: "uint8", value: uint8(7), wantInt: 7, wantFloat: 7},
		{name: "float32", value: float32(7), wantInt: 7, wantFloat: 7},
		{name: "float64", value: 7.0, wantInt: 7, wantFloat: 7},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			asInt, err := evaluation.Evaluate[int](flag(tt.value), "f", evalCtx, flagCtx, 0)
			require.NoError(t, err)
			assert.Equal(t, tt.wantInt, asInt.Value)

			asFloat, err := evaluation.Evaluate[float64](flag(tt.value), "f", evalCtx, flagCtx, 0)
			require.NoError(t, err)
			assert.InDelta(t, tt.wantFloat, asFloat.Value, 0)
		})
	}
}
