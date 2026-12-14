package yamlsafe_test

import (
	"bytes"
	"io"
	"testing"

	"github.com/stretchr/testify/assert"
	"gopkg.in/yaml.v3"

	"github.com/blackbirdworks/semaphore/pkgs/yamlsafe"
)

func TestUnmarshalAndDecode(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		text string
		want error
	}{
		{"plain", "a: 1\n", nil},
		{"syntax error", "a: [\n", nil},
		{"merge of an unhashable key", "{<<,000,{}}", yamlsafe.ErrPanic},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var viaUnmarshal map[string]any

			errUnmarshal := yamlsafe.Unmarshal([]byte(tt.text), &viaUnmarshal)

			var viaDecode map[string]any

			errDecode := yamlsafe.Decode(yaml.NewDecoder(bytes.NewReader([]byte(tt.text))), &viaDecode)

			if tt.want != nil {
				assert.ErrorIs(t, errUnmarshal, tt.want)
				assert.ErrorIs(t, errDecode, tt.want)

				return
			}

			assert.NotErrorIs(t, errUnmarshal, yamlsafe.ErrPanic)
			assert.NotErrorIs(t, errDecode, yamlsafe.ErrPanic)
		})
	}
}

func TestDecodeKeepsEOF(t *testing.T) {
	t.Parallel()

	var out map[string]any

	assert.ErrorIs(t, yamlsafe.Decode(yaml.NewDecoder(bytes.NewReader(nil)), &out), io.EOF)
}
