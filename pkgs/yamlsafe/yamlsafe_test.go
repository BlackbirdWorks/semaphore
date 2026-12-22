package yamlsafe_test

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"testing"

	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"github.com/blackbirdworks/semaphore/pkgs/yamlsafe"
)

var errPanicOnPurpose = errors.New("never reached")

type panicsOnDecode struct{}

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

// A panic of our own code inside an UnmarshalYAML method is not hidden as a bad file: the error names the type of the
// panic and its place, and holds nothing of the document.
func TestUnmarshalNamesThePanicOfOurOwnCode(t *testing.T) {
	t.Parallel()

	var out struct {
		Field panicsOnDecode `yaml:"field"`
	}

	err := yamlsafe.Unmarshal([]byte("field: secret-looking-text\n"), &out)

	require.ErrorIs(t, err, yamlsafe.ErrPanic)
	require.ErrorContains(t, err, "runtime.boundsError")
	require.ErrorContains(t, err, "UnmarshalYAML")
	require.NotContains(t, err.Error(), "secret-looking-text")
}

func (*panicsOnDecode) UnmarshalYAML(node *yaml.Node) error {
	return fmt.Errorf("%w: %c", errPanicOnPurpose, node.Value[len(node.Value)+1])
}

func TestDecodeNode(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr   error
		name      string
		text      string
		wantInMsg string
		wantVal   string
		wantPanic bool
	}{
		{name: "plain node decodes", text: "key: value\n", wantVal: "value"},
		{name: "merge of an unhashable key", text: "{<<,000,{}}", wantErr: yamlsafe.ErrPanic},
		{
			name:      "custom UnmarshalYAML panic names type without leaking value",
			text:      "field: secret-node-text\n",
			wantErr:   yamlsafe.ErrPanic,
			wantPanic: true,
			wantInMsg: "runtime.boundsError",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var node yaml.Node

			require.NoError(t, yaml.Unmarshal([]byte(tt.text), &node))

			if tt.wantPanic {
				var out struct {
					Field panicsOnDecode `yaml:"field"`
				}

				err := yamlsafe.DecodeNode(&node, &out)
				require.ErrorIs(t, err, tt.wantErr)
				require.ErrorContains(t, err, tt.wantInMsg)
				require.NotContains(t, err.Error(), "secret-node-text")

				return
			}

			var out map[string]any

			err := yamlsafe.DecodeNode(&node, &out)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)

				return
			}

			require.NoError(t, err)
			require.Equal(t, tt.wantVal, out["key"])
		})
	}
}
