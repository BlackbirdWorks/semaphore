package flagspec_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
)

// A key that the spanAttributes of a flag do not have is an error, with its path; an unknown key elsewhere in the
// flag is still only reported.
func TestUnmarshalFlags_SpanAttributesUnknownKey(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		format      string
		body        string
		wantErrText string
		wantUnknown []string
	}{
		{
			name: frozenYAML, format: frozenYAML, body: "f:\n  spanAttributes:\n    requestHeader: [x]\n",
			wantErrText: "f.spanAttributes.requestHeader",
		},
		{
			name: "json", format: "json", body: `{"f":{"spanAttributes":{"requestHeader":["x"]}}}`,
			wantErrText: "f.spanAttributes.requestHeader",
		},
		{
			name: "right keys", format: frozenYAML, body: "f:\n  spanAttributes:\n    requestHeaders: [x]\n",
		},
		{
			name: "an unknown key of the flag", format: frozenYAML, body: "f:\n  later: 1\n",
			wantUnknown: []string{"f.later"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, info, err := flagspec.UnmarshalFlags([]byte(tt.body), tt.format)
			if tt.wantErrText != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tt.wantErrText)
				assert.Contains(t, err.Error(), "unknown key")

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.wantUnknown, info.UnknownFields)
		})
	}
}
