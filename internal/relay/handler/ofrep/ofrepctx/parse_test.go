package ofrepctx_test

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/handler/ofrep/ofrepctx"
	"github.com/blackbirdworks/semaphore/internal/relay/model"
	"github.com/blackbirdworks/semaphore/modules/core/evalcore"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

// seeds are the bodies of the tests and of the fuzz target: the shapes that the standard decoder reads in its own way.
func seeds() []string {
	return []string{
		`{"context":{"targetingKey":"u1","tier":"vip","n":5,"rate":1.5,"ok":true,"off":false,"opt":null}}`,
		`{"context":{"targetingKey":"u1","device":{"os":"ios","tags":["a","b"],"deep":{"x":[1,[2,{}]]}},` +
			`"groups":["a","b"],"none":[],"zero":{}}}`,
		`{"context":{}}`,
		` {  "context" :  { "a" : 1 , "b" : [ 1 , 2 ] }  } `,
		"{\"context\":{\"a\":\r\n\t1}}",
		`{"context":{"a":1,"a":2}}`,
		`{"context":{"a":{"b":1,"b":2}}}`,
		`{"context":{"a":"x","a":1}}`,
		`{"context":{"a\u0062":1}}`,
		`{"context":{"a":"\ud83d\ude00"}}`,
		`{"context":{"a":"\ud83d"}}`,
		"{\"context\":{\"a\":\"\xff\"}}",
		"{\"context\":{\"\xff\":1}}",
		`{"context":{"a":"é"}}`,
		`{"context":{"":1}}`,
		`{"context":{"a":1e3,"b":1E-2,"c":123456789012345678901234567890}}`,
		`{"context":{"a":123456789012345,"b":1234567890123456,"c":-0,"d":-0.0,"e":0.5}}`,
		`{"context":{"a":01}}`,
		`{"context":{"a":-}}`,
		`{"context":{"a":1.}}`,
		`{"context":{"a":.5}}`,
		`{"context":{"a":+1}}`,
		`{"context":{"a":tru}}`,
		`{"context":{"a":nul}}`,
		`{"context":{"a":[1,]}}`,
		`{"context":{"a":[,1]}}`,
		`{"context":{"a":{"b":}}}`,
		`{"context":{"a":1,}}`,
		`{"context":{,"a":1}}`,
		`{"context":null}`,
		`{"context":[]}`,
		`{"context":"x"}`,
		`{"Context":{"a":1}}`,
		`{"context":{"a":1},"extra":2}`,
		`{"extra":2,"context":{"a":1}}`,
		`{"context":{"a":1}} x`,
		`{"context":{"a":1}}{}`,
		`{"context":{"a":1}`,
		`{"context":{"a":"unterminated}}`,
		"{\"context\":{\"a\":\"\x01\"}}",
		`{"context":{"a":"tab	inside"}}`,
		`{"context":{"a":"a\/b"}}`,
		`{"context":{"a":-0,"b":-1,"c":10,"d":0,"e":1.0,"f":-0.5,"g":100000000000000,"h":999999999999999}}`,
		`{"context":{"a":+1}}`,
		`{"context":{"a":1 2}}`,
		`{"context":{"a":00}}`,
		`{"context":{"a":-01}}`,
		`{"context":{"a":--1}}`,
		`{"context":{"a":٣}}`,
		`{"context":{"a":９}}`,
		`{"context":{"a":9223372036854775807}}`,
		`{"context":{"a":-9223372036854775808}}`,
		`{"context":{"a":99999999999999999999}}`,
		`{"context":{"a":` + strings.Repeat(`9`, 400) + `}}`,
		`{"context":{"a":"` + strings.Repeat(`x`, 2000) + `","n":7}}`,
		`{"context":{"a":` + strings.Repeat(`[`, 16) + `1` + strings.Repeat(`]`, 16) + `}}`,
		`{"context":{"a":` + strings.Repeat(`[`, 17) + `1` + strings.Repeat(`]`, 17) + `}}`,
		`{"context":{"a":` + strings.Repeat(`[`, 18) + `1` + strings.Repeat(`]`, 18) + `}}`,
		`{"context":{"a":` + strings.Repeat(`{"b":`, 16) + `1` + strings.Repeat(`}`, 16) + `}}`,
		`{"context":{"a":` + strings.Repeat(`{"b":`, 17) + `1` + strings.Repeat(`}`, 17) + `}}`,
		`{"context":{"a":` + strings.Repeat(`{"b":`, 18) + `1` + strings.Repeat(`}`, 18) + `}}`,
		`{"context":{"a":` + strings.Repeat(`{"b":`, 17) + `[1,2.0,3.5]` + strings.Repeat(`}`, 17) + `}}`,
		`{"context":{"a":` + strings.Repeat(`{"b":`, 18) + `[1,2.0,3.5]` + strings.Repeat(`}`, 18) + `}}`,
		`{}`,
		``,
		`[]`,
		`null`,
		`{"context":{"a":` + strings.Repeat(`[`, 40) + strings.Repeat(`]`, 40) + `}}`,
		`{"context":{"a":` + strings.Repeat(`[`, 20) + strings.Repeat(`]`, 20) + `}}`,
		`{"context":{"a":` + strings.Repeat(`{"b":`, 33) + `1` + strings.Repeat(`}`, 33) + `}}`,
		`{"context":{"a":` + strings.Repeat(`{"b":`, 20) + `1` + strings.Repeat(`}`, 20) + `}}`,
	}
}

// reference is what the relay decodes a body with when Parse does not answer for it.
func reference(data []byte) (map[string]any, error) {
	var decoded model.OFREPEvalFlagRequest

	err := jsonkit.Unmarshal(data, &decoded)
	if err != nil {
		return nil, fmt.Errorf("standard decoder: %w", err)
	}

	return decoded.Context, nil
}

// settled is the context as the relay holds it: the whole numbers of the decoder's floats are ints, where
// [evalcore.ConvertEvaluationCtxFromRequest] reaches them. Parse reads them as ints already, for the same levels.
func settled(ctx map[string]any) map[string]any {
	evalcore.ConvertEvaluationCtxFromRequest("", ctx)

	return ctx
}

func TestParse_AgreesWithStandardDecoder(t *testing.T) {
	t.Parallel()

	for _, body := range seeds() {
		t.Run(body[:min(len(body), 40)], func(t *testing.T) {
			t.Parallel()

			got, ok := ofrepctx.Parse([]byte(body))
			if !ok {
				return
			}

			want, err := reference([]byte(body))
			require.NoError(t, err)

			want, got = settled(want), settled(got)
			assert.Equal(t, want, got)
			assert.Equal(t, fmt.Sprintf("%#v", want), fmt.Sprintf("%#v", got))
		})
	}
}

func TestParse_Answers(t *testing.T) {
	t.Parallel()

	tests := []struct {
		want map[string]any
		name string
		body string
	}{
		{name: "empty", body: `{"context":{}}`, want: map[string]any{}},
		{
			name: "scalars",
			body: ` {"context" : {"targetingKey":"u1","s":"x","n":5,"f":-1.5,"t":true,"o":false,"z":null}} `,
			want: map[string]any{
				"targetingKey": "u1", "s": "x", "n": 5, "f": -1.5, "t": true, "o": false, "z": nil,
			},
		},
		{
			name: "nested object and list",
			body: `{"context":{"d":{"os":"ios","deep":{"x":[1,[2,{}]]}},"g":["a","b"],"none":[],"zero":{}}}`,
			want: map[string]any{
				"d": map[string]any{
					"os":   "ios",
					"deep": map[string]any{"x": []any{1, []any{2, map[string]any{}}}},
				},
				"g":    []any{"a", "b"},
				"none": []any{},
				"zero": map[string]any{},
			},
		},
		{name: "empty key", body: `{"context":{"":1}}`, want: map[string]any{"": 1}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, ok := ofrepctx.Parse([]byte(tt.body))
			require.True(t, ok)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestParse_LeavesToTheStandardDecoder(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		body string
	}{
		{name: "duplicate key", body: `{"context":{"a":1,"a":2}}`},
		{name: "duplicate key nested", body: `{"context":{"a":{"b":1,"b":2}}}`},
		{name: "escape in key", body: `{"context":{"a\u0062":1}}`},
		{name: "escape in value", body: `{"context":{"a":"\ud83d\ude00"}}`},
		{name: "non-ASCII value", body: `{"context":{"a":"é"}}`},
		{name: "invalid UTF-8 value", body: "{\"context\":{\"a\":\"\xff\"}}"},
		{name: "exponent", body: `{"context":{"a":1e3}}`},
		{name: "long number", body: `{"context":{"a":1234567890123456}}`},
		{name: "leading zero", body: `{"context":{"a":01}}`},
		{name: "trailing comma in object", body: `{"context":{"a":1,}}`},
		{name: "trailing comma in list", body: `{"context":{"a":[1,]}}`},
		{name: "null context", body: `{"context":null}`},
		{name: "case variant name", body: `{"Context":{"a":1}}`},
		{name: "extra field", body: `{"context":{"a":1},"extra":2}`},
		{name: "trailing data", body: `{"context":{"a":1}} x`},
		{name: "truncated", body: `{"context":{"a":1}`},
		{name: "control character", body: "{\"context\":{\"a\":\"\x01\"}}"},
		{name: "too deep", body: `{"context":{"a":` + strings.Repeat(`[`, 40) + strings.Repeat(`]`, 40) + `}}`},
		{name: "empty", body: ``},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, ok := ofrepctx.Parse([]byte(tt.body))
			assert.False(t, ok)
			assert.Nil(t, got)
		})
	}
}

// FuzzFlatOFREPContext holds [ofrepctx.Parse] to the standard decoder: whenever Parse answers, the standard decoder
// accepts the body and reads the same context, key for key and value for value, with the same kinds of value.
func FuzzFlatOFREPContext(f *testing.F) {
	for _, body := range seeds() {
		f.Add([]byte(body))
	}

	f.Fuzz(func(t *testing.T, data []byte) {
		got, ok := ofrepctx.Parse(data)
		if !ok {
			assert.Nil(t, got)

			return
		}

		want, err := reference(data)
		require.NoError(t, err, "Parse answered for a body that the standard decoder rejects: %q", data)
		// the printed form tells -0 from 0 and one number type from another, which Equal does not
		want, got = settled(want), settled(got)
		assert.Equal(t, want, got, "body: %q", data)
		assert.Equal(t, fmt.Sprintf("%#v", want), fmt.Sprintf("%#v", got), "body: %q", data)
	})
}
