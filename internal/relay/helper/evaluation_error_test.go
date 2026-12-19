package helper_test

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/internal/relay/helper"
)

func TestEvaluationErrorDetails(t *testing.T) {
	t.Parallel()

	const (
		pathText   = "impossible to find bucketingKey in context: nested key not found: user.address.id"
		fixedKey   = "Error: Empty targeting key"
		fixedBuck  = "Error: Empty bucketing key"
		fixedFlag  = "Error while evaluating the flag: f"
		configText = "variation secret-name: a number that JSON cannot carry"
	)

	const keyMissing = "TARGETING_KEY_MISSING"

	tests := []struct {
		name    string
		code    string
		details string
		want    string
		expose  bool
	}{
		{name: "bucketing path, not exposed", code: keyMissing, details: pathText, want: fixedKey},
		{name: "bucketing path, exposed", expose: true, code: keyMissing, details: pathText,
			want: pathText},
		{name: "ordinary empty targeting key", code: keyMissing, details: fixedKey, want: fixedKey},
		{name: "empty bucketing key", code: keyMissing, details: fixedBuck, want: fixedBuck},
		{name: "invalid bucketing key value", code: keyMissing, details: "invalid bucketing key",
			want: fixedKey},
		{name: "general", code: "GENERAL", details: pathText, want: fixedFlag},
		{name: "flag configuration", code: "FLAG_CONFIG", details: configText, want: fixedFlag},
		{name: "flag configuration, exposed", expose: true, code: "FLAG_CONFIG", details: configText, want: configText},
		{name: "type mismatch without details", code: "TYPE_MISMATCH", want: ""},
		{name: "flag not found without details", code: "FLAG_NOT_FOUND", want: ""},
		{name: "provider not ready without details", code: "PROVIDER_NOT_READY", want: ""},
		{name: "invalid context", code: "INVALID_CONTEXT", details: "bad", want: fixedFlag},
		{name: "parse error", code: "PARSE_ERROR", details: "bad", want: fixedFlag},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, helper.EvaluationErrorDetails(tt.expose, tt.code, tt.details, "f"))
		})
	}
}
