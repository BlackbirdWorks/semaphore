package flagspec_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
)

const spanJSON = "json"

// A key that the spanAttributes of a flag do not have does not stop the file: it is reported as an unknown field, like
// an unknown key anywhere else in the flag, with the flag and the key and no value.
func TestUnmarshalFlags_SpanAttributesUnknownKey(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		format      string
		body        string
		wantErrText string
		wantUnknown []string
		wantHeaders []string
	}{
		{
			name: frozenYAML, format: frozenYAML,
			body:        "f:\n  spanAttributes:\n    requestHeader: [secret]\n    requestHeaders: [x]\n",
			wantUnknown: []string{"f.spanAttributes.requestHeader"}, wantHeaders: []string{"x"},
		},
		{
			name: spanJSON, format: spanJSON,
			body:        `{"f":{"spanAttributes":{"requestHeader":["secret"],"requestHeaders":["x"]}}}`,
			wantUnknown: []string{"f.spanAttributes.requestHeader"}, wantHeaders: []string{"x"},
		},
		{
			name: "right keys", format: frozenYAML, body: "f:\n  spanAttributes:\n    requestHeaders: [x]\n",
			wantHeaders: []string{"x"},
		},
		{name: "an empty block", format: frozenYAML, body: "f:\n  spanAttributes:\n"},
		{name: "an empty mapping", format: frozenYAML, body: "f:\n  spanAttributes: {}\n"},
		{name: textNull, format: "json", body: `{"f":{"spanAttributes":null}}`},
		{
			name: "the keys are case sensitive", format: frozenYAML,
			body:        "f:\n  spanAttributes:\n    RequestHeaders: [x]\n",
			wantUnknown: []string{"f.spanAttributes.RequestHeaders"},
		},
		{
			name: "a merge key carries its keys", format: frozenYAML,
			body:        "base: &b\n  requestHeaders: [x]\n  later: 1\nf:\n  spanAttributes:\n    <<: *b\n",
			wantUnknown: []string{"base.later", "base.requestHeaders", "f.spanAttributes.later"},
			wantHeaders: []string{"x"},
		},
		{
			name: "an unknown key of the flag", format: frozenYAML, body: "f:\n  later: 1\n",
			wantUnknown: []string{"f.later"},
		},
		{
			name: "a known key of the wrong type", format: frozenYAML,
			body: "f:\n  spanAttributes:\n    requestHeaders: 5\n", wantErrText: "f.spanAttributes.requestHeaders",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			flags, info, err := flagspec.UnmarshalFlags([]byte(tt.body), tt.format)
			if tt.wantErrText != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tt.wantErrText)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.wantUnknown, info.UnknownFields)

			for _, path := range info.UnknownFields {
				assert.NotContains(t, path, "secret")
			}

			if tt.wantHeaders != nil {
				require.NotNil(t, flags["f"].SpanAttributes)
				assert.Equal(t, tt.wantHeaders, flags["f"].SpanAttributes.RequestHeaders)
			}
		})
	}
}
