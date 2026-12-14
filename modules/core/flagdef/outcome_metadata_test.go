package flagdef_test

import (
	"reflect"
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
	namedUser = "named-user"
	ruleNamed = "named"
)

func outcomeFlag(metadata map[string]any, disabled bool) *flagdef.InternalFlag {
	flag := &flagdef.InternalFlag{
		Metadata:   &metadata,
		Variations: &map[string]*any{"on": new(any(true)), variantOff: new(any(false))},
		Rules: &[]flagdef.Rule{
			{Name: new(ruleNamed), Query: new(`key eq "named-user"`), VariationResult: new("on")},
			{Query: new(`key eq "plain-user"`), VariationResult: new("on")},
		},
		DefaultRule: &flagdef.Rule{VariationResult: new("off")},
	}
	if disabled {
		flag.Disable = new(true)
	}

	return flag
}

func pointerOf(m map[string]any) uintptr { return reflect.ValueOf(m).Pointer() }

// A validated flag builds the metadata of its answers once and every answer shares it; a flag that was not validated
// or whose metadata holds a container builds a map for each answer, as before.
func TestInternalFlag_AnswersShareTheirMetadata(t *testing.T) {
	t.Parallel()

	nested := map[string]any{teamPlan: "a", tagsName: []any{"x"}}
	tests := []struct {
		metadata     map[string]any
		want         map[string]any
		name         string
		user         string
		disabled     bool
		skipValidate bool
		wantShared   bool
	}{
		{name: "named rule", metadata: map[string]any{teamPlan: "a"}, user: namedUser, wantShared: true,
			want: map[string]any{teamPlan: "a", ruleNameKey: ruleNamed}},
		{name: "rule without name", metadata: map[string]any{teamPlan: "a"}, user: "plain-user", wantShared: true,
			want: map[string]any{teamPlan: "a"}},
		{name: "default rule", metadata: map[string]any{teamPlan: "a"}, user: segOther, wantShared: true,
			want: map[string]any{teamPlan: "a"}},
		{name: "disabled", metadata: map[string]any{teamPlan: "a"}, user: segOther, disabled: true, wantShared: true,
			want: map[string]any{teamPlan: "a"}},
		{name: "no metadata", metadata: nil, user: namedUser, wantShared: true,
			want: map[string]any{ruleNameKey: ruleNamed}},
		{name: "container in the metadata", metadata: nested, user: namedUser, wantShared: false,
			want: map[string]any{teamPlan: "a", tagsName: []any{"x"}, ruleNameKey: ruleNamed}},
		{name: "container, disabled", metadata: nested, user: segOther, disabled: true, wantShared: false,
			want: map[string]any{teamPlan: "a", tagsName: []any{"x"}}},
		{name: "not validated", metadata: map[string]any{teamPlan: "a"}, user: namedUser, skipValidate: true,
			wantShared: false, want: map[string]any{teamPlan: "a", ruleNameKey: ruleNamed}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			svc := flagdef.NewService()
			flag := outcomeFlag(tt.metadata, tt.disabled)

			if !tt.skipValidate {
				require.NoError(t, flag.IsValid(svc))
			}

			ctx := ffcontext.NewEvaluationContextBuilder(tt.user).Build()
			_, first := flag.Value(fixtures.FlagKeyBare, ctx, flagdef.Context{Service: svc})
			_, second := flag.Value(fixtures.FlagKeyBare, ctx, flagdef.Context{Service: svc})

			assert.Equal(t, tt.want, first.Metadata)
			assert.Equal(t, tt.want, second.Metadata)
			assert.Equal(t, tt.wantShared, pointerOf(first.Metadata) == pointerOf(second.Metadata),
				"whether the two answers hold the same map")
			assert.Equal(t, tt.wantShared, first.MetadataShared, "the answer says whether its map is shared")

			if tt.metadata != nil {
				assert.NotContains(t, tt.metadata, ruleNameKey, "the metadata of the flag is not changed")
			}
		})
	}
}

// A scheduled flag builds the metadata of the steps that are due, once, and its answers share it.
func TestInternalFlag_ScheduledAnswersShareTheirMetadata(t *testing.T) {
	t.Parallel()

	svc := flagdef.NewService()
	flag := outcomeFlag(map[string]any{teamPlan: "a"}, false)
	flag.Scheduled = &[]flagdef.ScheduledStep{
		{Date: flagspec.UTCPtr(clocktest.Instant().Add(-time.Hour)), Version: new("v2")},
	}
	require.NoError(t, flag.IsValid(svc))

	ctx := ffcontext.NewEvaluationContextBuilder(namedUser).Build()
	_, first := flag.Value(fixtures.FlagKeyBare, ctx, flagdef.Context{Service: svc})
	_, second := flag.Value(fixtures.FlagKeyBare, ctx, flagdef.Context{Service: svc})

	want := map[string]any{teamPlan: "a", ruleNameKey: ruleNamed}
	assert.Equal(t, want, first.Metadata)
	assert.Equal(t, pointerOf(first.Metadata), pointerOf(second.Metadata))
}
