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
		{name: "broken json", format: "json", content: `{"f": `, wantErr: errPrefix},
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
