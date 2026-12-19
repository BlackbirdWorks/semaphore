package corehttp_test

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const nestedBucketingFlags = `
nested:
  variations: {a: a, b: b}
  bucketingKey: user.address.id
  defaultRule: {name: default, percentage: {a: 50, b: 50}}
needkey:
  variations: {a: a, b: b}
  defaultRule: {name: default, percentage: {a: 50, b: 50}}
`

// With the errors not exposed, no answer of an evaluation route names the bucketing path of a flag: a flag whose
// bucketing key is a path that the context lacks answers the fixed text of a missing targeting key, as an ordinary
// missing targeting key does.
func TestEvaluationErrorDetails_BucketingPath(t *testing.T) {
	t.Parallel()

	rig := newV2With(t, &v2Options{flags: nestedBucketingFlags})
	handler, _ := rig.chain(t)

	tests := []struct {
		name string
		path string
		body string
	}{
		{name: routeBulk, path: pathBulk, body: `{"context":{"targetingKey":"u"}}`},
		{name: "all flags", path: pathAllFlags, body: `{"evaluationContext":{"key":"u"}}`},
		{
			name: "legacy evaluation", path: "/v1/feature/nested/eval",
			body: `{"evaluationContext":{"key":"u"},"defaultValue":"a"}`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, tt.path, strings.NewReader(tt.body))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set(xAPIKey, tenantKey)

			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)

			require.Equal(t, http.StatusOK, rec.Code)
			assert.NotContains(t, rec.Body.String(), "user.address.id")
			assert.NotContains(t, rec.Body.String(), "nested key not found")
			assert.Contains(t, rec.Body.String(), "TARGETING_KEY_MISSING")
			assert.Contains(t, rec.Body.String(), "Error: Empty targeting key")
		})
	}
}
