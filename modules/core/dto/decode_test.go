package dto_test

import (
	"encoding/json/jsontext"
	"errors"
	"strings"
	"testing"

	"github.com/pelletier/go-toml/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"github.com/blackbirdworks/semaphore/modules/core/dto"
)

const (
	formatYAML = "yaml"
	formatTOML = "toml"
	errPrefix  = "decoding the flags: "
)

const formatJSON = "json"

const (
	flagOK   = `flag "ok"`
	flagA    = `flag "a": `
	flagWord = "flag "
)

func TestConvertToFlagStruct(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		format  string
		content string
		wantErr string
	}{
		{
			name:    "yaml",
			format:  formatYAML,
			content: "f:\n  variations: {a: true, b: false}\n  defaultRule: {variation: a}\n",
		},
		{name: "any other name is yaml", format: "unknown", content: "f:\n  variations: {a: true}\n"},
		{
			name:    "json",
			format:  "JSON",
			content: `{"f": {"variations": {"a": true}, "defaultRule": {"variation": "a"}}}`,
		},
		{
			name:    "toml",
			format:  formatTOML,
			content: "[f]\n[f.variations]\na = true\n[f.defaultRule]\nvariation = \"a\"\n",
		},
		{name: "broken json", format: formatJSON, content: `{"f": `, wantErr: errPrefix},
		{
			name:    "repeated name then a truncated file",
			format:  formatJSON,
			content: `{"f":{},"f":{}`,
			wantErr: errPrefix,
		},
		{
			name:    "repeated name then a second value",
			format:  formatJSON,
			content: `{"f":{},"f":{}} {}`,
			wantErr: errPrefix,
		},
		{name: "repeated name then garbage", format: formatJSON, content: `{"f":{},"f":{}} x`, wantErr: errPrefix},
		{
			name:    "repeated name then a name that stops",
			format:  formatJSON,
			content: `{"f":{},"f":{},"ab`,
			wantErr: errPrefix,
		},
		{name: "json with a second value", format: formatJSON, content: `{"f":{}} {}`, wantErr: errPrefix},
		{name: "json with garbage after it", format: formatJSON, content: `{"f":{}} x`, wantErr: errPrefix},
		{name: "json with a trailing comma", format: formatJSON, content: `{"f":{},}`, wantErr: errPrefix},
		{name: "json that stops after the name", format: formatJSON, content: `{"f"`, wantErr: errPrefix},
		{name: "json with a name that stops", format: formatJSON, content: `{"abc`, wantErr: errPrefix},
		{name: "json that stops after the brace", format: formatJSON, content: `{`, wantErr: errPrefix},
		{name: "json that is empty", format: formatJSON, content: ``, wantErr: errPrefix},
		{name: "json that is not an object", format: formatJSON, content: `[1]`, wantErr: errPrefix},
		{name: "json flag of the wrong type", format: formatJSON, content: `{"f": 1}`, wantErr: `"/f"`},
		{
			name:    "json flag of the wrong type, written twice",
			format:  formatJSON,
			content: `{"f":{},"f":1}`,
			wantErr: flagF,
		},
		{
			name: "json flag written twice is the last one", format: formatJSON,
			content: `{"f":{"variations":{"a":true}},"f":{"variations":{"b":false}}}`,
		},
		{name: "broken toml", format: formatTOML, content: "[f", wantErr: errPrefix},
		{name: "broken yaml", format: formatYAML, content: "f: [", wantErr: errPrefix},
		{
			name:    "yaml merge of a mapping with an unhashable key is an error, not a panic",
			format:  formatYAML,
			content: "0: &x #0\n1: {<<,000,{}}",
			wantErr: "the YAML reader failed on this document",
		},
		{
			name:    "yaml cyclic alias is rejected",
			format:  formatYAML,
			content: "a: &a [*a]\n",
			wantErr: dto.ErrYAMLTooComplex.Error(),
		},
		{
			name:   "yaml exponential alias bomb is rejected",
			format: formatYAML,
			content: "a: &a [\"x\",\"x\",\"x\",\"x\",\"x\",\"x\",\"x\",\"x\",\"x\",\"x\"]\n" +
				"b: &b [*a,*a,*a,*a,*a,*a,*a,*a,*a,*a]\n" +
				"c: &c [*b,*b,*b,*b,*b,*b,*b,*b,*b,*b]\n" +
				"d: &d [*c,*c,*c,*c,*c,*c,*c,*c,*c,*c]\n" +
				"e: &e [*d,*d,*d,*d,*d,*d,*d,*d,*d,*d]\n" +
				"f: &f [*e,*e,*e,*e,*e,*e,*e,*e,*e,*e]\n" +
				"g: &g [*f,*f,*f,*f,*f,*f,*f,*f,*f,*f]\n",
			wantErr: dto.ErrYAMLTooComplex.Error(),
		},
		{
			name:   "yaml plain multi-flag document succeeds",
			format: formatYAML,
			content: "f:\n  variations: {a: true, b: false}\n  defaultRule: {variation: a}\n" +
				"g:\n  variations: {a: true, b: false}\n  defaultRule: {variation: b}\n",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			flags, err := dto.ConvertToFlagStruct([]byte(tt.content), tt.format)

			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)

				return
			}

			require.NoError(t, err)
			assert.Contains(t, flags, "f")
		})
	}
}

func TestDecodeFlagsError(t *testing.T) {
	t.Parallel()

	cause := assert.AnError

	require.ErrorIs(t, dto.DecodeFlagsError(cause), cause)
	assert.Equal(t, errPrefix+cause.Error(), dto.DecodeFlagsError(cause).Error())
}

func TestConvertToFlagStruct_JSONNull(t *testing.T) {
	t.Parallel()

	flags, err := dto.ConvertToFlagStruct([]byte(`null`), formatJSON)
	require.NoError(t, err)
	assert.Nil(t, flags)
}

func TestConvertToFlagStruct_NamesTheFlag(t *testing.T) {
	t.Parallel()

	const good = "ok:\n  variations: {a: true}\n"

	tests := []struct {
		name    string
		format  string
		content string
		want    string
		notWant string
	}{
		{
			name:    "yaml, the last flag",
			format:  formatYAML,
			content: good + "second:\n  variations: {a: true}\nlast:\n  variations: 1\n",
			want:    `flag "last": `,
			notWant: flagOK,
		},
		{
			name:    "yaml, a nested rule",
			format:  formatYAML,
			content: good + "nested:\n  variations: {a: true}\n  targeting:\n    - query: a\n      variation: [1]\n",
			want:    `flag "nested": `,
			notWant: flagOK,
		},
		{
			name:    "yaml, a key with a quote and a line break",
			format:  formatYAML,
			content: "\"a\\\"b\\nc\":\n  variations: 1\n",
			want:    `flag "a\"b\nc": `,
		},
		{
			name:    "yaml, a very long key",
			format:  formatYAML,
			content: strings.Repeat("k", 500) + ":\n  variations: 1\n",
			want:    `flag "` + strings.Repeat("k", 63) + `…": `,
			notWant: strings.Repeat("k", 65),
		},
		{
			name:    "yaml, an error no flag shows",
			format:  formatYAML,
			content: good + "bad: [\n",
			notWant: flagWord,
		},
		{name: "yaml, not a mapping", format: formatYAML, content: "- 1\n- 2\n", notWant: "flag "},
		{
			name:    "toml, the last flag",
			format:  formatTOML,
			content: "[ok]\n[ok.variations]\na = true\n[last]\nvariations = 1\n",
			want:    `flag "last": `,
			notWant: flagOK,
		},
		{
			name:    "toml, a key with a quote",
			format:  formatTOML,
			content: "['a\"b']\nvariations = 1\n",
			want:    `flag "a\"b": `,
		},
		{
			name:    "toml, a key written twice in a table",
			format:  formatTOML,
			content: "[a]\nversion = \"1\"\nversion = \"2\"\n",
			want:    flagA,
		},
		{
			name:    "toml, a table written twice",
			format:  formatTOML,
			content: "[ok]\nversion = \"1\"\n[b]\nversion = \"1\"\n[b]\nversion = \"2\"\n",
			want:    `flag "b": `,
			notWant: flagOK,
		},
		{
			name:    "toml, a dotted table",
			format:  formatTOML,
			content: "[ok]\nversion = \"1\"\n[a.defaultRule]\nvariation = 1\n",
			want:    flagA,
			notWant: flagOK,
		},
		{
			name:    "toml, an array of tables",
			format:  formatTOML,
			content: "[[a.targeting]]\nquery = 1\n",
			want:    flagA,
		},
		{
			name:    "toml, a dotted key written twice",
			format:  formatTOML,
			content: "a.version = \"1\"\na.version = \"2\"\n",
			want:    flagA,
		},
		{
			name:    "toml, a quoted key with a dot",
			format:  formatTOML,
			content: "[\"a.b\"]\nversion = 1\n",
			want:    `flag "a.b": `,
		},
		{name: "toml, a syntax error", format: formatTOML, content: "[f", notWant: "flag "},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, err := dto.ConvertToFlagStruct([]byte(tt.content), tt.format)
			require.Error(t, err)
			assert.Contains(t, err.Error(), tt.want)

			if tt.notWant != "" {
				assert.NotContains(t, err.Error(), tt.notWant)
			}

			// the key never adds a line of its own: its line break is escaped
			assert.NotContains(t, strings.SplitN(err.Error(), ": yaml", 2)[0], "\n")
		})
	}
}

func TestConvertToFlagStruct_NamedErrorsKeepTheirTypes(t *testing.T) {
	t.Parallel()

	_, err := dto.ConvertToFlagStruct([]byte("f:\n  variations: 1\n"), formatYAML)
	require.Error(t, err)
	assert.Contains(t, err.Error(), `flag "f"`)

	_, isYAML := errors.AsType[*yaml.TypeError](err)
	assert.True(t, isYAML)

	_, err = dto.ConvertToFlagStruct([]byte("[f]\nvariations = 1\n"), formatTOML)
	require.Error(t, err)
	assert.Contains(t, err.Error(), `flag "f"`)

	_, isTOML := errors.AsType[*toml.DecodeError](err)
	assert.True(t, isTOML)
}

// TestConvertToFlagStruct_DecoderErrorsKeepTheirTextAndTypes is the error of a file that does not parse: its text is
// the decoder text with the usual lead and nothing else, and the error of the decoder is reachable through it.
func TestConvertToFlagStruct_DecoderErrorsKeepTheirTextAndTypes(t *testing.T) {
	t.Parallel()

	_, jsonErr := dto.ConvertToFlagStruct([]byte(`{"a": {"variations": `), formatJSON)
	require.Error(t, jsonErr)

	syntax, isSyntax := errors.AsType[*jsontext.SyntacticError](jsonErr)
	require.True(t, isSyntax)
	assert.Equal(t, errPrefix+syntax.Error(), jsonErr.Error())

	_, tomlErr := dto.ConvertToFlagStruct([]byte("[a\nvariations = 1\n"), formatTOML)
	require.Error(t, tomlErr)

	decode, isDecode := errors.AsType[*toml.DecodeError](tomlErr)
	require.True(t, isDecode)
	assert.Equal(t, errPrefix+decode.Error(), tomlErr.Error())
	require.ErrorIs(t, tomlErr, decode)
}

func TestConvertToFlagStruct_ChunkedYAML(t *testing.T) {
	t.Parallel()

	buildFlags := func(count int, badAt int) string {
		var buf strings.Builder

		for i := range count {
			_, _ = buf.WriteString("flag_")
			_, _ = buf.WriteString(strings.Repeat("0", 4-len(itoa(i))))
			_, _ = buf.WriteString(itoa(i))
			_, _ = buf.WriteString(":\n")

			if i == badAt {
				_, _ = buf.WriteString("  variations: 1\n")
			} else {
				_, _ = buf.WriteString("  variations: {a: true}\n")
			}
		}

		return buf.String()
	}

	tests := []struct {
		name      string
		wantErr   string
		count     int
		badAt     int
		wantFlags int
	}{
		{name: "more than one chunk decodes all flags", count: 160, badAt: -1, wantFlags: 160},
		{name: "error in second chunk names the flag", count: 160, badAt: 140, wantErr: `flag "flag_0140"`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			body := buildFlags(tt.count, tt.badAt)
			flags, err := dto.ConvertToFlagStruct([]byte(body), formatYAML)

			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)

				return
			}

			require.NoError(t, err)
			assert.Len(t, flags, tt.wantFlags)
		})
	}
}

func TestConvertToFlagStruct_YAMLAnchorsAndLimits(t *testing.T) {
	t.Parallel()

	buildSharedAnchorDoc := func(flagCount, itemCount int) string {
		var buf strings.Builder

		_, _ = buf.WriteString(
			"flag_0000:\n  variations: {a: true, b: false}\n  defaultRule: {variation: a}\n  metadata:\n    items: &shared\n",
		)
		for i := range itemCount {
			_, _ = buf.WriteString("      - item_")
			_, _ = buf.WriteString(itoa(i))
			_, _ = buf.WriteString("\n")
		}

		for i := 1; i < flagCount; i++ {
			_, _ = buf.WriteString("flag_")
			_, _ = buf.WriteString(strings.Repeat("0", 4-len(itoa(i))))
			_, _ = buf.WriteString(itoa(i))
			_, _ = buf.WriteString(
				":\n  variations: {a: true, b: false}\n  defaultRule: {variation: a}\n  metadata:\n    items: *shared\n",
			)
		}

		return buf.String()
	}

	buildUnusedAnchorDoc := func(flagCount int) string {
		var buf strings.Builder

		for i := range flagCount {
			_, _ = buf.WriteString("flag_")
			_, _ = buf.WriteString(strings.Repeat("0", 4-len(itoa(i))))
			_, _ = buf.WriteString(itoa(i))

			if i == 0 {
				_, _ = buf.WriteString(":\n  variations: &unused {a: true}\n")
			} else {
				_, _ = buf.WriteString(":\n  variations: {a: true}\n")
			}
		}

		return buf.String()
	}

	tests := []struct {
		wantErr   error
		name      string
		body      string
		wantFlags int
	}{
		{
			name:      "1000 flags sharing 1000-item anchored list",
			body:      buildSharedAnchorDoc(1000, 1000),
			wantFlags: 1000,
		},
		{
			name:      "multi-flag document with unused anchor decodes cleanly",
			body:      buildUnusedAnchorDoc(160),
			wantFlags: 160,
		},
		{
			name:    "deeply nested non-alias YAML exceeds depth limit",
			body:    "a:\n  variations:\n    x: " + strings.Repeat("[", 205) + strings.Repeat("]", 205) + "\n",
			wantErr: dto.ErrYAMLTooComplex,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			flags, err := dto.ConvertToFlagStruct([]byte(tt.body), formatYAML)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)

				return
			}

			require.NoError(t, err)
			assert.Len(t, flags, tt.wantFlags)
		})
	}
}

func itoa(num int) string {
	if num == 0 {
		return "0"
	}

	var buf [12]byte

	pos := len(buf)
	for num > 0 {
		pos--
		buf[pos] = byte('0' + num%10)
		num /= 10
	}

	return string(buf[pos:])
}
