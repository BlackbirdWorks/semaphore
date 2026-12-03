package dto_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/dto"
)

const (
	formatYAML = "yaml"
	formatTOML = "toml"
	errPrefix  = "decoding the flags: "
)

const formatJSON = "json"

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
			wantErr: `flag "f"`,
		},
		{
			name: "json flag written twice is the last one", format: formatJSON,
			content: `{"f":{"variations":{"a":true}},"f":{"variations":{"b":false}}}`,
		},
		{name: "broken toml", format: formatTOML, content: "[f", wantErr: errPrefix},
		{name: "broken yaml", format: formatYAML, content: "f: [", wantErr: errPrefix},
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
