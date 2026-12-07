package jsonkit_test

import (
	"math"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

func TestAppendString(t *testing.T) {
	t.Parallel()

	const asciiControlLimit = 0x20

	baseCases := []struct {
		name string
		in   string
	}{
		{name: "empty", in: ""},
		{name: "plain ascii", in: "hello_world-123"},
		{name: "html escapes", in: `<script>a & b > c</script>`},
		{name: "quotes and backslash", in: `"a\b"`},
		{name: "js line separators", in: "a\u2028b\u2029c"},
		{name: "del char", in: "a\x7fb"},
		{name: "invalid utf8", in: "a\xff\xfe\x80b"},
		{name: "unicode", in: "café 🚀 αβγ"},
	}

	cases := make([]struct {
		name string
		in   string
	}, 0, len(baseCases)+asciiControlLimit)
	cases = append(cases, baseCases...)

	for ctrl := range byte(asciiControlLimit) {
		cases = append(cases, struct {
			name string
			in   string
		}{
			name: "ctrl_" + string([]byte{'0' + ctrl/10, '0' + ctrl%10}),
			in:   "x" + string([]byte{ctrl}) + "y",
		})
	}

	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			want, err := jsonkit.Marshal(tt.in)
			require.NoError(t, err)

			got := jsonkit.AppendString(nil, tt.in)
			assert.Equal(t, string(want), string(got))
		})
	}
}

func TestAppendValue(t *testing.T) {
	t.Parallel()

	type customStruct struct {
		Name string `json:"name"`
	}

	cases := []struct {
		in      any
		name    string
		wantErr bool
	}{
		{name: "nil", in: nil},
		{name: "true", in: true},
		{name: "false", in: false},
		{name: "string", in: "ok<>&"},
		{name: "int", in: -42},
		{name: "int32", in: int32(-7)},
		{name: "int64", in: int64(9007199254740993)},
		{name: "uint", in: uint(9)},
		{name: "uint32", in: uint32(11)},
		{name: "uint64", in: uint64(18446744073709551615)},
		{name: "float zero", in: 0.0},
		{name: "float neg zero", in: math.Copysign(0, -1)},
		{name: "float small", in: 1.5},
		{name: "float exp low", in: 1e-7},
		{name: "float exp low 2", in: 1e-10},
		{name: "float exp low 3", in: 1e-100},
		{name: "float exp edge", in: 1e-6},
		{name: "float exp high", in: 1e21},
		{name: "float exp high 3", in: 1e100},
		{name: "float exp below", in: 1e20},
		{name: "float32", in: float32(3.25)},
		{name: "float32 exp edge", in: float32(1e-6)},
		{name: "float32 exp low", in: float32(1e-7)},
		{name: "float32 exp high", in: float32(1e21)},
		{name: "float nan", in: math.NaN(), wantErr: true},
		{name: "float inf", in: math.Inf(1), wantErr: true},
		{name: "number", in: jsonkit.Number("1.50")},
		{name: "whitespace number", in: jsonkit.Number(" 1 ")},
		{name: "empty number", in: jsonkit.Number("")},
		{name: "bad number", in: jsonkit.Number("nope"), wantErr: true},
		{name: "nil map", in: map[string]any(nil)},
		{name: "empty map", in: map[string]any{}},
		{name: "one map", in: map[string]any{"k": "v"}},
		{name: "small map", in: map[string]any{"b": 2, "a": 1, "c": true}},
		{name: "large map", in: map[string]any{
			"k1": 1, "k2": 2, "k3": 3, "k4": 4, "k5": 5, "k6": 6, "k7": 7, "k8": 8, "k9": 9, "k10": 10,
		}},
		{name: "one map error", in: map[string]any{"bad": math.NaN()}, wantErr: true},
		{name: "multi map error", in: map[string]any{"ok": 1, "bad": math.NaN()}, wantErr: true},
		{name: "nil slice", in: []any(nil)},
		{name: "empty slice", in: []any{}},
		{name: "slice", in: []any{1, "two", false, nil, map[string]any{"x": 3}}},
		{name: "slice error", in: []any{1, math.NaN()}, wantErr: true},
		{name: "custom struct", in: customStruct{Name: "alpha"}},
	}

	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			want, wantErr := jsonkit.Marshal(tt.in)
			got, gotErr := jsonkit.AppendValue(nil, tt.in)

			if tt.wantErr {
				require.Error(t, wantErr)
				require.Error(t, gotErr)

				return
			}

			require.NoError(t, wantErr)
			require.NoError(t, gotErr)
			assert.Equal(t, string(want), string(got))
		})
	}
}

func TestAppend_CyclicContainers(t *testing.T) {
	t.Parallel()

	cyclicMap := map[string]any{}
	cyclicMap["self"] = cyclicMap

	_, wantMapErr := jsonkit.Marshal(cyclicMap)
	_, gotMapErr := jsonkit.AppendMap(nil, cyclicMap)

	require.Error(t, wantMapErr)
	require.Error(t, gotMapErr)

	cyclicSlice := make([]any, 1)
	cyclicSlice[0] = cyclicSlice

	_, wantSliceErr := jsonkit.Marshal(cyclicSlice)
	_, gotSliceErr := jsonkit.AppendSlice(nil, cyclicSlice)

	require.Error(t, wantSliceErr)
	require.Error(t, gotSliceErr)
}

func TestEstimateValueBytes(t *testing.T) {
	t.Parallel()

	cases := []struct {
		in   any
		name string
		want int
	}{
		{name: "nil", in: nil, want: 5},
		{name: "string", in: "abc", want: 5},
		{name: "bool", in: true, want: 5},
		{name: "number", in: 42, want: 12},
		{name: "complex", in: []any{1, 2}, want: 20},
	}

	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, jsonkit.EstimateValueBytes(tt.in))
		})
	}
}

func TestEstimateMapBytes(t *testing.T) {
	t.Parallel()

	cases := []struct {
		in   map[string]any
		name string
		want int
	}{
		{name: "empty", in: map[string]any{}, want: 0},
		{name: "one string", in: map[string]any{"k": "val"}, want: 24},
		{name: "mixed", in: map[string]any{"a": 1, "b": true}, want: 41},
	}

	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, jsonkit.EstimateMapBytes(tt.in))
		})
	}
}
