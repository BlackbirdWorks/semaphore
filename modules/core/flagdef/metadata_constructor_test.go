package flagdef_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

const (
	metadataUser = "metadata-user"
	metadataBar  = "bar"
	metadataFoo  = "foo"
	ruleNameKey  = "evaluatedRuleName"
	sharedKey    = "key1"
	sharedValue  = "value1"
)

const ownerKey = "owner"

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

// the details handed to the caller belong to the evaluation: editing the metadata or the rule name
// must not change the next evaluations (the scheduled flag is memoized and shared).
func TestInternalFlag_ScheduledSteps_ReturnedDetailsAreNotShared(t *testing.T) {
	t.Parallel()

	metadata := func() *map[string]any {
		return &map[string]any{
			"release": map[string]any{ownerKey: teamPlan, tagsName: []any{"a", map[string]any{"k": "v"}}},
		}
	}

	tests := []struct {
		name string
		flag func(base time.Time) *flagdef.InternalFlag
		// wantRuleName is the name of the rule reported by the second evaluation, empty when none matched
		wantRuleName string
	}{
		{
			name:         "rule matched",
			wantRuleName: "rule",
			flag: func(base time.Time) *flagdef.InternalFlag {
				return &flagdef.InternalFlag{
					Metadata:   metadata(),
					Variations: &map[string]*any{"A": new(any("a"))},
					Rules: &[]flagdef.Rule{{
						Name: new("rule"), Query: new(`key eq "user"`),
						VariationResult: new("A"),
					}},
					DefaultRule: &flagdef.Rule{VariationResult: new("A")},
					Scheduled: &[]flagdef.ScheduledStep{{
						Date:    flagspec.UTCPtr(base.Add(-time.Hour)),
						Version: new("v2"),
					}},
				}
			},
		},
		{
			name:         "rule selection error",
			wantRuleName: "",
			flag: func(base time.Time) *flagdef.InternalFlag {
				return &flagdef.InternalFlag{
					Metadata:   metadata(),
					Variations: &map[string]*any{"A": new(any("a"))},
					// no default rule: the selection of the variation fails
					Scheduled: &[]flagdef.ScheduledStep{{
						Date:    flagspec.UTCPtr(base.Add(-time.Hour)),
						Version: new("v2"),
					}},
				}
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			flg := tt.flag(clocktest.Instant())
			ctx := ffcontext.NewEvaluationContextBuilder(fixtures.ContextKindUser).Build()
			_, first := flg.Value(fixtures.FlagKeyBare, ctx, flagdef.Context{Service: flagdef.NewService()})
			rel, ok := first.Metadata["release"].(map[string]any)
			require.True(t, ok)

			rel[ownerKey] = changedName
			tags, ok := rel["tags"].([]any)
			require.True(t, ok)

			tags[0] = changedName
			tagMap, ok := tags[1].(map[string]any)
			require.True(t, ok)

			tagMap["k"] = changedName

			if first.RuleName != nil {
				*first.RuleName = changedName
			}

			_, second := flg.Value(fixtures.FlagKeyBare, ctx, flagdef.Context{Service: flagdef.NewService()})
			assert.Equal(t, *metadata(), withoutRuleName(second.Metadata))

			gotRuleName := ""
			if second.RuleName != nil {
				gotRuleName = *second.RuleName
			}

			assert.Equal(t, tt.wantRuleName, gotRuleName)
		})
	}
}

func withoutRuleName(m map[string]any) map[string]any {
	out := make(map[string]any, len(m))
	for k, v := range m {
		if k != "evaluatedRuleName" {
			out[k] = v
		}
	}

	return out
}
