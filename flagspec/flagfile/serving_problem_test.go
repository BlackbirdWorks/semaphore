package flagfile_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec/flagfile"
)

func TestServingProblem(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		format    string
		body      string
		wantInMsg string
	}{
		{name: "toml is skipped", format: formatTOML, body: "invalid = ["},
		{
			name:   "valid yaml",
			format: formatYAML,
			body:   "f:\n  variations: {on: true}\n  defaultRule: {variation: on}\n",
		},
		{
			name:   "valid json",
			format: formatJSON,
			body:   `{"f":{"variations":{"on":true},"defaultRule":{"variation":"on"}}}`,
		},
		{
			name:      "invalid yaml syntax",
			format:    formatYAML,
			body:      "f: [",
			wantInMsg: "the relay refuses the file",
		},
		{
			name:      "unknown default variation fails validation",
			format:    formatYAML,
			body:      "f:\n  variations: {on: true}\n  defaultRule: {variation: missing}\n",
			wantInMsg: "the relay refuses the file",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := flagfile.ServingProblem([]byte(tt.body), tt.format)
			if tt.wantInMsg == "" {
				require.NoError(t, err)

				return
			}

			require.Error(t, err)
			assert.Contains(t, err.Error(), tt.wantInMsg)
		})
	}
}
