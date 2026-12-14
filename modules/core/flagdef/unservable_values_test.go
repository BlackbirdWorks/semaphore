package flagdef_test

import (
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
)

const (
	nonFiniteText = "NaN or infinity"
	badKeyText    = "map key that JSON cannot carry"
)

// A value that cannot be put in an answer (a NaN or an infinity at any depth, a map key that JSON cannot write as a
// name) makes the flag invalid, in a variation and in the metadata; an integer key and a string key are served.
func TestInternalFlag_IsValid_UnservableValues(t *testing.T) {
	t.Parallel()

	tests := []struct {
		value   any
		name    string
		wantErr string
	}{
		{name: "a number", value: 1.5},
		{name: "a NaN", value: math.NaN(), wantErr: nonFiniteText},
		{name: "a float32 infinity", value: float32(math.Inf(1)), wantErr: nonFiniteText},
		{name: "a float32", value: float32(1.5)},
		{name: "an infinity in a list", value: []any{1.0, math.Inf(-1)}, wantErr: nonFiniteText},
		{
			name:    "a NaN in a map",
			value:   map[string]any{"a": map[string]any{"b": math.NaN()}},
			wantErr: nonFiniteText,
		},
		{name: "integer keys", value: map[any]any{1: "a", int8(2): "b", uint16(3): "c", int64(4): "d", uint(5): "e"}},
		{name: "a timestamp key", value: map[any]any{time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC): "x"}},
		{name: "a string key of a map of any keys", value: map[any]any{"a": 1}},
		{name: "a null key", value: map[any]any{nil: "a"}, wantErr: badKeyText},
		{name: "a boolean key", value: map[any]any{true: "a"}, wantErr: badKeyText},
		{name: "a float key", value: map[any]any{1.5: "a"}, wantErr: badKeyText},
		{name: "a NaN under an integer key", value: map[any]any{1: math.NaN()}, wantErr: nonFiniteText},
		{
			name:    "a float key deep in a list",
			value:   []any{map[string]any{"a": map[any]any{2.5: 1}}},
			wantErr: "map key",
		},
	}

	for _, tt := range tests {
		t.Run("variation, "+tt.name, func(t *testing.T) {
			t.Parallel()

			svc := flagdef.NewService()
			t.Cleanup(svc.Close)

			variations := map[string]*any{"a": new(tt.value), "b": new(tt.value)}
			flag := flagdef.InternalFlag{Variations: &variations, DefaultRule: &flagdef.Rule{VariationResult: new("a")}}

			err := flag.IsValid(svc)
			if tt.wantErr == "" {
				require.NoError(t, err)

				return
			}

			require.Error(t, err)
			require.ErrorContains(t, err, "variation a: ")
			require.ErrorContains(t, err, tt.wantErr)
		})

		t.Run("metadata, "+tt.name, func(t *testing.T) {
			t.Parallel()

			svc := flagdef.NewService()
			t.Cleanup(svc.Close)

			variations := map[string]*any{"a": new(any(1)), "b": new(any(2))}
			metadata := map[string]any{"m": tt.value}
			flag := flagdef.InternalFlag{
				Variations: &variations, Metadata: &metadata, DefaultRule: &flagdef.Rule{VariationResult: new("a")},
			}

			err := flag.IsValid(svc)
			if tt.wantErr == "" {
				require.NoError(t, err)

				return
			}

			require.Error(t, err)
			require.ErrorContains(t, err, "metadata: ")
			require.ErrorContains(t, err, tt.wantErr)
		})
	}
}
