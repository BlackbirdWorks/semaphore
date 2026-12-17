package model_test

import (
	"math"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/flagstate"
	"github.com/blackbirdworks/semaphore/internal/relay/model"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

// stockResult has the fields of an evaluation result and none of its methods: the stock encoder writes it, the
// reference that the token path of [model.OFREPEvaluateSuccessResponse] must give the same bytes as.
//
//nolint:govet // fieldalignment: field order is the serialized key order
type stockResult struct {
	Key      string         `json:"key"`
	Value    any            `json:"value,omitzero"`
	Reason   string         `json:"reason"`
	Variant  string         `json:"variant"`
	Metadata map[string]any `json:"metadata,omitempty"`
}

// stockRelayResult is [stockResult] with the metadata of the relay as a struct.
//
//nolint:govet // fieldalignment: field order is the serialized key order
type stockRelayResult struct {
	Key      string               `json:"key"`
	Value    any                  `json:"value,omitzero"`
	Reason   string               `json:"reason"`
	Variant  string               `json:"variant"`
	Metadata *model.RelayMetadata `json:"metadata,omitempty"`
}

type pinInner struct {
	Name string `json:"name"`
}

type pinStruct struct {
	Text  string    `json:"text"`
	Inner *pinInner `json:"inner,omitempty"`
	List  []int     `json:"list"`
	Count int       `json:"count"`
}

const nilName = "nil"

func pinEncoded(t *testing.T, value any) flagstate.EncodedValue {
	t.Helper()

	enc, err := flagstate.EncodeValue(value)
	require.NoError(t, err)

	return enc
}

func pinValues(t *testing.T) map[string]any {
	t.Helper()

	var nilMap map[string]any

	var nilSlice []int

	inner := &pinInner{Name: "<in>"}

	return map[string]any{
		"true":           true,
		"false":          false,
		"empty string":   "",
		"plain":          "plain",
		"html":           "a<b>c&d",
		"separators":     "x y z",
		"quote":          `say "hi"`,
		"backslash":      `a\b`,
		"control":        "tab\there\x01end\n",
		"invalid utf8":   "ok\xff\xfeend",
		"emoji":          "grin \U0001F600 é",
		"int":            42,
		"negative int":   -7,
		"int64 big":      int64(1<<53 + 1),
		"int64 min":      int64(math.MinInt64),
		"uint64 max":     uint64(math.MaxUint64),
		"float whole":    float64(3),
		"float fraction": 1.5,
		"float exponent": 1e21,
		"float tiny":     1e-7,
		"float neg zero": math.Copysign(0, -1),
		"float max":      math.MaxFloat64,
		"number":         jsonkit.Number("1.50"),
		"number empty":   jsonkit.Number(""),
		nilName:          nil,
		"nil map":        nilMap,
		"empty map":      map[string]any{},
		"nil slice":      nilSlice,
		"empty slice":    []int{},
		"nested map":     map[string]any{"b": []any{1, "<x>", nil}, "a": map[string]any{"z": 1.0, "y": true}},
		"slice":          []any{1, "two", 3.5, false, nil},
		"struct":         pinStruct{Text: "t&", Inner: inner, List: []int{1, 2}, Count: 3},
		"pointer":        inner,
		"nil pointer":    (*pinInner)(nil),
		"encoded object": pinEncoded(t, map[string]any{"k": "<v>", "a": []int{1}}),
		"encoded string": pinEncoded(t, "a<b"),
		"encoded number": pinEncoded(t, 1.0),
	}
}

func pinMetadata(t *testing.T) map[string]map[string]any {
	t.Helper()

	return map[string]map[string]any{
		nilName:     nil,
		"empty":     {},
		"one":       {"a": 1},
		"order":     {"zeta": 1, "alpha": 2, "Mid": 3, "beta": 4, "10": 5, "9": 6},
		"upper":     {"B": 1, "a": 2, "A": 3, "b": 4},
		"escapes":   {"a<b": 1, "q\"k": 2, "back\\slash": 3, "line\nbreak": 4, "sep ": 5, "amp&": 6, "bad\xff": 7},
		"empty key": {"": "empty", "x": "y"},
		"mixed": {
			"bool": true, "string": "a<b", "int": 5, "int64": int64(1) << 60, "uint64": uint64(math.MaxUint64),
			"float": 2.0, nilName: nil, "slice": []any{1, "x"}, "map": map[string]any{"n": 1},
			"struct": pinStruct{Text: "s", List: []int{}}, "encoded": pinEncoded(t, []string{"e"}),
			"number": jsonkit.Number("1e3"),
		},
	}
}

// The token path of an evaluation result writes the bytes of the stock encoder for every kind of value and metadata.
func TestOFREPEvaluateSuccessResponse_TokenPathMatchesStockEncoder(t *testing.T) {
	t.Parallel()

	type row struct {
		value    any
		metadata map[string]any
	}

	rows := map[string]row{}
	for name, value := range pinValues(t) {
		rows["value "+name] = row{value: value}
	}

	for name, metadata := range pinMetadata(t) {
		rows["metadata "+name] = row{value: "v", metadata: metadata}
	}

	for name, value := range pinValues(t) {
		rows["metadata value "+name] = row{value: true, metadata: map[string]any{"k": value}}
	}

	for name, tt := range rows {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			got, gotErr := jsonkit.Marshal(&model.OFREPEvaluateSuccessResponse{
				Key: "k<", Value: tt.value, Reason: reasonStatic, Variant: "A&", Metadata: tt.metadata,
			})
			want, wantErr := jsonkit.Marshal(&stockResult{
				Key: "k<", Value: tt.value, Reason: reasonStatic, Variant: "A&", Metadata: tt.metadata,
			})

			require.NoError(t, wantErr)
			require.NoError(t, gotErr)
			assert.Equal(t, string(want), string(got))
		})
	}
}

// A value that has no JSON encoding is refused by both paths.
func TestOFREPEvaluateSuccessResponse_TokenPathRefusesWhatStockRefuses(t *testing.T) {
	t.Parallel()

	tests := map[string]any{
		"NaN":               math.NaN(),
		"positive infinity": math.Inf(1),
		"negative infinity": math.Inf(-1),
		"channel":           make(chan int),
		"function":          func() {},
		"bad number":        jsonkit.Number("abc"),
		"unheld encoding":   flagstate.EncodedValue{},
	}

	for name, value := range tests {
		for _, where := range []string{"value", "metadata"} {
			t.Run(name+" in "+where, func(t *testing.T) {
				t.Parallel()

				var got, want error

				if where == "value" {
					_, got = jsonkit.Marshal(&model.OFREPEvaluateSuccessResponse{
						Key: "k", Value: value, Reason: "", Variant: "", Metadata: nil,
					})
					_, want = jsonkit.Marshal(&stockResult{Key: "k", Value: value})
				} else {
					meta := map[string]any{"k": value}
					_, got = jsonkit.Marshal(&model.OFREPEvaluateSuccessResponse{
						Key: "k", Value: nil, Reason: "", Variant: "", Metadata: meta,
					})
					_, want = jsonkit.Marshal(&stockResult{Key: "k", Metadata: meta})
				}

				require.Error(t, want)
				require.Error(t, got)
			})
		}
	}
}

// The metadata of the relay, written field by field as tokens, is the bytes of the stock encoder of the struct.
func TestOFREPEvaluateRelayResponse_TokenPathMatchesStockEncoder(t *testing.T) {
	t.Parallel()

	tests := map[string]*model.RelayMetadata{
		"none": {},
		"all": {
			EvaluatedRuleName: "rule<&> ", LegacyCacheable: true, Cacheable: true, DefaultRule: true,
			SegmentStatus: model.SegmentStatusStoreError,
		},
		"rule name only": {EvaluatedRuleName: "r\xff\"\\"},
		"legacy only":    {LegacyCacheable: true},
		"cacheable only": {Cacheable: true},
		"default only":   {DefaultRule: true},
		"stale":          {SegmentStatus: model.SegmentStatusStale},
		"not configured": {SegmentStatus: model.SegmentStatusNotConfigured},
		"flags, no rule": {LegacyCacheable: true, Cacheable: true, SegmentStatus: model.SegmentStatusStale},
		"unknown status": {SegmentStatus: model.SegmentStatus(200)},
		"nil metadata":   nil,
	}

	for name, meta := range tests {
		for _, value := range []any{nil, "<v>", 1.5} {
			t.Run(name, func(t *testing.T) {
				t.Parallel()

				got, gotErr := jsonkit.Marshal(&model.OFREPEvaluateRelayResponse{
					Key: "k", Value: value, Reason: reasonStatic, Variant: "A", Metadata: meta,
				})

				want, wantErr := jsonkit.Marshal(&stockRelayResult{
					Key: "k", Value: value, Reason: reasonStatic, Variant: "A", Metadata: meta,
				})

				require.Equal(t, wantErr == nil, gotErr == nil, "stock: %v, token: %v", wantErr, gotErr)
				assert.Equal(t, string(want), string(got))
			})
		}
	}
}
