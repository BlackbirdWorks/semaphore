package yamlsafe_test

import (
	"bytes"
	"io"
	"testing"

	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"github.com/blackbirdworks/semaphore/pkgs/yamlsafe"
)

func TestUnmarshalAndDecode(t *testing.T) {
	t.Parallel()

	tests := []struct {
		want error
		name string
		text string
	}{
		{nil, "plain", "a: 1\n"},
		{nil, "syntax error", "a: [\n"},
		{yamlsafe.ErrPanic, "merge of an unhashable key", "{<<,000,{}}"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var viaUnmarshal map[string]any

			errUnmarshal := yamlsafe.Unmarshal([]byte(tt.text), &viaUnmarshal)

			var viaDecode map[string]any

			errDecode := yamlsafe.Decode(yaml.NewDecoder(bytes.NewReader([]byte(tt.text))), &viaDecode)

			if tt.want != nil {
				require.ErrorIs(t, errUnmarshal, tt.want)
				require.ErrorIs(t, errDecode, tt.want)

				return
			}

			require.NotErrorIs(t, errUnmarshal, yamlsafe.ErrPanic)
			require.NotErrorIs(t, errDecode, yamlsafe.ErrPanic)
		})
	}
}

func TestDecodeKeepsEOF(t *testing.T) {
	t.Parallel()

	var out map[string]any

	require.ErrorIs(t, yamlsafe.Decode(yaml.NewDecoder(bytes.NewReader(nil)), &out), io.EOF)
}
