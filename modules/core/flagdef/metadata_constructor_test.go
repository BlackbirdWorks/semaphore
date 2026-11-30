package flagdef_test

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
)

const (
	metadataUser = "metadata-user"
	metadataBar  = "bar"
	metadataFoo  = "foo"
	ruleNameKey  = "evaluatedRuleName"
	sharedKey    = "key1"
	sharedValue  = "value1"
)

// metadataFlag is a flag that serves "on" to metadataUser through the rule ruleName, and "off" to the others.
func metadataFlag(metadata map[string]any, ruleName *string) *flagdef.InternalFlag {
	flag := &flagdef.InternalFlag{
		Variations: &map[string]*any{"on": new(any(true)), variantOff: new(any(false))},
		Rules: &[]flagdef.Rule{
			{Name: ruleName, Query: new(`key eq "` + metadataUser + `"`), VariationResult: new("on")},
		},
		DefaultRule: &flagdef.Rule{VariationResult: new(variantOff)},
	}
	if metadata != nil {
		flag.Metadata = &metadata
	}

	return flag
}

// TestInternalFlag_Value_Metadata checks the metadata of the result: the metadata of the flag, plus the name of the
// rule that matched when it has one.
func TestInternalFlag_Value_Metadata(t *testing.T) {
	t.Parallel()

	tests := []struct {
		flagMetadata map[string]any
		ruleName     *string
		want         map[string]any
		name         string
		userKey      string
	}{
		{name: "nil metadata, default rule", userKey: segOther, ruleName: new("test-rule"), want: nil},
		{name: "nil metadata, unnamed rule", userKey: metadataUser, want: nil},
		{name: "nil metadata, empty rule name", userKey: metadataUser, ruleName: new(""), want: nil},
		{
			name:     "nil metadata, named rule",
			userKey:  metadataUser,
			ruleName: new("test-rule"),
			want:     map[string]any{ruleNameKey: "test-rule"},
		},
		{
			name:         "metadata, default rule",
			userKey:      segOther,
			ruleName:     new("test-rule"),
			flagMetadata: map[string]any{metadataFoo: metadataBar},
			want:         map[string]any{metadataFoo: metadataBar},
		},
		{
			name:         "metadata, unnamed rule",
			userKey:      metadataUser,
			flagMetadata: map[string]any{metadataFoo: metadataBar},
			want:         map[string]any{metadataFoo: metadataBar},
		},
		{
			name:         "metadata, empty rule name",
			userKey:      metadataUser,
			ruleName:     new(""),
			flagMetadata: map[string]any{metadataFoo: metadataBar},
			want:         map[string]any{metadataFoo: metadataBar},
		},
		{
			name:         "metadata, named rule",
			userKey:      metadataUser,
			ruleName:     new("test-rule"),
			flagMetadata: map[string]any{metadataFoo: metadataBar},
			want:         map[string]any{metadataFoo: metadataBar, ruleNameKey: "test-rule"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			flag := metadataFlag(tt.flagMetadata, tt.ruleName)
			_, details := flag.Value("flag", ffcontext.NewEvaluationContext(tt.userKey),
				flagdef.Context{Service: flagdef.NewService()})

			assert.Equal(t, tt.want, details.Metadata)
		})
	}
}

// TestInternalFlag_Value_MetadataSharedByFlags checks that flags that share one metadata map each return their own
// rule name, with the shared map left as it was.
func TestInternalFlag_Value_MetadataSharedByFlags(t *testing.T) {
	t.Parallel()

	shared := map[string]any{sharedKey: sharedValue}
	svc := flagdef.NewService()

	for i := range 1000 {
		ruleName := fmt.Sprintf("rule-%d", i)

		t.Run(ruleName, func(t *testing.T) {
			t.Parallel()

			flag := metadataFlag(shared, &ruleName)
			_, details := flag.Value(
				"flag",
				ffcontext.NewEvaluationContext(metadataUser),
				flagdef.Context{Service: svc},
			)

			assert.Equal(t, map[string]any{sharedKey: sharedValue, ruleNameKey: ruleName}, details.Metadata)
			assert.Equal(t, map[string]any{sharedKey: sharedValue}, shared)
		})
	}
}
