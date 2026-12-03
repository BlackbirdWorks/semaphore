package jsonkit_test

import (
	jsonv2 "encoding/json/v2"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

const (
	literalOne = "1.0"
	wantPlain  = `{"a":"x"}`
	badUTF8    = "{\"a\":\"x\xff\"}"
)

type holder struct {
	Num  jsonkit.Number `json:"num"`
}

func TestWire(t *testing.T) {
	t.Parallel()

	var nilMap map[string]int

	tests := []struct {
		name  string
		value any
		want  string
	}{
		{name: "sorted keys", value: map[string]int{"b": 1, "a": 2}, want: `{"a":2,"b":1}`},
		{name: "nil slice is null", value: []int(nil), want: `null`},
		{name: "nil map is null", value: nilMap, want: `null`},
		{name: "html is escaped", value: "<a&b>", want: "\"\\u003ca\\u0026b\\u003e\""},
		{name: "line separators are escaped", value: "\u2028", want: "\"\\u2028\""},
		{name: "invalid utf8 is replaced", value: "x\xff", want: "\"x�\""},
		{name: "a number keeps its spelling", value: jsonkit.Number("1.50e3"), want: `1.50e3`},
		{name: "the empty number is zero", value: jsonkit.Number(""), want: `0`},
		{
			name:  "a number in a struct",
			value: holder{Num: "12345678901234567890"},
			want:  `{"num":12345678901234567890}`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := jsonv2.Marshal(tt.value, jsonkit.Wire())
			require.NoError(t, err)
			assert.Equal(t, tt.want, string(got))
		})
	}

	_, err := jsonv2.Marshal(jsonkit.Number("abc"), jsonkit.Wire())
	require.ErrorIs(t, err, jsonkit.ErrNotNumber)
}

func TestReadableAndIndented(t *testing.T) {
	t.Parallel()

	got, err := jsonv2.Marshal("<a>", jsonkit.Readable())
	require.NoError(t, err)
	assert.Equal(t, `"<a>"`, string(got))

	got, err = jsonv2.Marshal(map[string]int{"a": 1}, jsonkit.Indented("  "))
	require.NoError(t, err)
	assert.Equal(t, "{\n  \"a\": 1\n}", string(got))
}

func TestLenient(t *testing.T) {
	t.Parallel()

	var plain struct {
		Key string `json:"key"`
	}

	require.NoError(t, jsonv2.Unmarshal([]byte(`{"KEY":"a","key":"b"}`), &plain, jsonkit.Lenient()))
	assert.Equal(t, "b", plain.Key)

	var text map[string]string

	require.NoError(t, jsonv2.Unmarshal([]byte(badUTF8), &text, jsonkit.Lenient()))
	assert.Equal(t, "x�", text["a"])

	var held holder

	require.NoError(t, jsonv2.Unmarshal([]byte(`{"num":1.0}`), &held, jsonkit.Lenient()))
	assert.Equal(t, holder{Num: literalOne}, held)

	held.Num = "5"

	require.NoError(t, jsonv2.Unmarshal([]byte(`{"num":null}`), &held, jsonkit.Lenient()))
	assert.Equal(t, jsonkit.Number("5"), held.Num)

	require.ErrorIs(t, jsonv2.Unmarshal([]byte(`{"num":"x"}`), &held, jsonkit.Lenient()), jsonkit.ErrNotNumber)

	var generic map[string]any

	require.NoError(
		t,
		jsonv2.Unmarshal([]byte(`{"a":{"x":1},"a":{"y":2},"b":[1,{"c":true}]}`), &generic, jsonkit.LenientReplacing()),
	)
	assert.Equal(t, map[string]any{"a": map[string]any{"y": 2.0}, "b": []any{1.0, map[string]any{"c": true}}}, generic)

	require.NoError(t, jsonv2.Unmarshal([]byte(`{"a":{"x":1},"a":[2]}`), &generic, jsonkit.LenientReplacing()))
	assert.Equal(t, []any{2.0}, generic["a"])

	require.Error(t, jsonv2.Unmarshal([]byte(`{"a":1e999}`), &generic, jsonkit.LenientReplacing()))

	// Lenient reads an any as v2 does: two objects of one name are merged
	merged := map[string]any{}

	require.NoError(t, jsonv2.Unmarshal([]byte(`{"a":{"x":1},"a":{"y":2}}`), &merged, jsonkit.Lenient()))
	assert.Equal(t, map[string]any{"a": map[string]any{"x": 1.0, "y": 2.0}}, merged)
}

func TestStrict(t *testing.T) {
	t.Parallel()

	var plain struct {
		Key string `json:"key"`
	}

	require.Error(t, jsonv2.Unmarshal([]byte(`{"key":"a","other":1}`), &plain, jsonkit.Strict()))
	require.NoError(t, jsonv2.Unmarshal([]byte(`{"KEY":"a"}`), &plain, jsonkit.Strict()))
}

func TestLiterals(t *testing.T) {
	t.Parallel()

	var got any

	require.NoError(t, jsonv2.Unmarshal(
		[]byte(`{"n":1.0,"s":"x","t":true,"f":false,"z":null,"l":[1e3,{"d":12345678901234567890}],"n":2.50}`),
		&got, jsonkit.LenientLiterals()))
	assert.Equal(t, map[string]any{
		"n": jsonkit.Number("2.50"), "s": "x", "t": true, "f": false, "z": nil,
		"l": []any{jsonkit.Number("1e3"), map[string]any{"d": jsonkit.Number("12345678901234567890")}},
	}, got)

	number := jsonkit.Number("1e3")

	asInt, err := jsonkit.Number("42").Int64()
	require.NoError(t, err)
	assert.Equal(t, int64(42), asInt)

	_, err = number.Int64()
	require.Error(t, err)

	asFloat, err := number.Float64()
	require.NoError(t, err)
	assert.InDelta(t, 1000.0, asFloat, 0)

	_, err = jsonkit.Number("x").Float64()
	require.Error(t, err)
	assert.Equal(t, "1e3", number.String())

	require.Error(t, jsonv2.Unmarshal([]byte(`{"a":`), &got, jsonkit.LenientLiterals()))
	require.Error(t, jsonv2.Unmarshal([]byte(`[1,`), &got, jsonkit.LenientLiterals()))
}

func TestLineAndValid(t *testing.T) {
	t.Parallel()

	out, err := jsonkit.MarshalLine(map[string]string{"a": "x"}, jsonkit.Wire())
	require.NoError(t, err)
	assert.JSONEq(t, wantPlain, string(out))
	assert.Equal(t, byte(10), out[len(out)-1])

	_, err = jsonkit.MarshalLine(make(chan int), jsonkit.Wire())
	require.Error(t, err)

	assert.True(t, jsonkit.Valid([]byte(`{"a":1,"a":2}`)))
	assert.True(t, jsonkit.Valid([]byte(badUTF8)))
	assert.False(t, jsonkit.Valid([]byte(`{"a":`)))
}

func TestLenientLiterals_KeepsTheTypedReaders(t *testing.T) {
	t.Parallel()

	type mixed struct {
		Any  any            `json:"any"`
		Num  jsonkit.Number `json:"num"`
		}

	const doc = `{"num":1.0,"any":{"n":1.0}}`

	tests := []struct {
		want mixed
		name string
		opts []jsonv2.Options
	}{
		{
			name: "lenient reads an any as float64",
			opts: []jsonv2.Options{jsonkit.Lenient()},
			want: mixed{Num: literalOne, Any: map[string]any{"n": 1.0}},
		},
		{
			name: "the literal set reads the number, the duration and the any",
			opts: []jsonv2.Options{jsonkit.LenientLiterals()},
			want: mixed{Num: literalOne, Any: map[string]any{"n": jsonkit.Number(literalOne)}},
		},
		{
			name: "the literal set after lenient is the same",
			opts: []jsonv2.Options{jsonkit.Lenient(), jsonkit.LenientLiterals()},
			want: mixed{Num: literalOne, Any: map[string]any{"n": jsonkit.Number(literalOne)}},
		},
		{
			name: "lenient after the literal set is the same",
			opts: []jsonv2.Options{jsonkit.LenientLiterals(), jsonkit.Lenient()},
			want: mixed{Num: literalOne, Any: map[string]any{"n": jsonkit.Number(literalOne)}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var got mixed

			require.NoError(t, jsonv2.Unmarshal([]byte(doc), &got, jsonv2.JoinOptions(tt.opts...)))
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestDirectFormsGiveTheBytesOfTheSets(t *testing.T) {
	t.Parallel()

	value := map[string]any{"b": []int(nil), "a": "<x&y> ", "c": map[string]int(nil), "d": jsonkit.Number("1.50")}

	viaSet, err := jsonv2.Marshal(value, jsonkit.Wire())
	require.NoError(t, err)

	direct, err := jsonkit.Marshal(value)
	require.NoError(t, err)
	assert.Equal(t, string(viaSet), string(direct))

	var out strings.Builder

	require.NoError(t, jsonkit.MarshalWrite(&out, value))
	assert.Equal(t, string(viaSet), out.String())

	_, err = jsonkit.Marshal(make(chan int))
	require.Error(t, err)
	require.Error(t, jsonkit.MarshalWrite(&out, make(chan int)))

	var key struct {
		Key string `json:"key"`
	}

	require.NoError(t, jsonkit.Unmarshal([]byte(`{"KEY":"a","key":"b"}`), &key))
	assert.Equal(t, "b", key.Key)
	require.Error(t, jsonkit.Unmarshal([]byte(`{`), &key))
}
