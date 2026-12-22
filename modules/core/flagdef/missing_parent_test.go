package flagdef_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
)

// TestInternalFlag_ValueMissingParent pins #805 at the flag: a rule term on a nested path whose parent attribute is
// missing from the evaluation context never matches, whatever the terms before it left behind.
func TestInternalFlag_ValueMissingParent(t *testing.T) {
	t.Parallel()

	proOrg := map[string]any{"tier": planPro}

	tests := []struct {
		name        string
		query       string
		org         any
		wantVariant string
	}{
		{name: "the issue", query: `plan eq "pro" and org.tier eq "pro"`, wantVariant: variantOff},
		{name: "ne", query: `plan eq "pro" and org.tier ne "free"`, wantVariant: variantOff},
		{name: "pr", query: `plan eq "pro" and org.tier pr`, wantVariant: variantOff},
		{name: "nested first", query: `org.tier eq "pro" and plan eq "pro"`, wantVariant: variantOff},
		{name: "not", query: `plan eq "pro" and not (org.tier eq "pro")`, wantVariant: variantOn},
		{name: "or", query: `plan eq "free" or org.tier ne "free"`, wantVariant: variantOff},
		{
			name: "parent present, leaf missing", query: `plan eq "pro" and org.tier ne "free"`,
			org: map[string]any{}, wantVariant: variantOff,
		},
		{
			name: "parent present, value present", query: `plan eq "pro" and org.tier eq "pro"`,
			org: proOrg, wantVariant: variantOn,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			svc := flagdef.NewService()
			flag := onOffFlag(queryRule("r", tt.query))
			require.NoError(t, flag.IsValid(svc))

			builder := ffcontext.NewEvaluationContextBuilder("k").AddCustom("plan", planPro)
			if tt.org != nil {
				builder = builder.AddCustom("org", tt.org)
			}

			_, details := flag.Value("f", builder.Build(), flagdef.Context{Service: svc})

			assert.Equal(t, tt.wantVariant, details.Variant)
		})
	}
}
