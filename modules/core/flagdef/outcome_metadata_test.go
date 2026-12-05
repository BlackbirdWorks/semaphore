package flagdef_test

import (
	"reflect"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

func outcomeFlag(metadata map[string]any, disabled bool) *flagdef.InternalFlag {
	flag := &flagdef.InternalFlag{
		Metadata:   &metadata,
		Variations: &map[string]*any{"on": new(any(true)), "off": new(any(false))},
		Rules: &[]flagdef.Rule{
			{Name: new("named"), Query: new(`key eq "named-user"`), VariationResult: new("on")},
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

	nested := map[string]any{"team": "a", "tags": []any{"x"}}
	tests := []struct {
		name         string
		metadata     map[string]any
		user         string
		disabled     bool
		skipValidate bool
		wantShared   bool
		want         map[string]any
	}{
		{name: "named rule", metadata: map[string]any{"team": "a"}, user: "named-user", wantShared: true,
			want: map[string]any{"team": "a", "evaluatedRuleName": "named"}},
		{name: "rule without name", metadata: map[string]any{"team": "a"}, user: "plain-user", wantShared: true,
			want: map[string]any{"team": "a"}},
		{name: "default rule", metadata: map[string]any{"team": "a"}, user: "other", wantShared: true,
			want: map[string]any{"team": "a"}},
		{name: "disabled", metadata: map[string]any{"team": "a"}, user: "other", disabled: true, wantShared: true,
			want: map[string]any{"team": "a"}},
		{name: "no metadata", metadata: nil, user: "named-user", wantShared: true,
			want: map[string]any{"evaluatedRuleName": "named"}},
		{name: "container in the metadata", metadata: nested, user: "named-user", wantShared: false,
			want: map[string]any{"team": "a", "tags": []any{"x"}, "evaluatedRuleName": "named"}},
		{name: "container, disabled", metadata: nested, user: "other", disabled: true, wantShared: false,
			want: map[string]any{"team": "a", "tags": []any{"x"}}},
		{name: "not validated", metadata: map[string]any{"team": "a"}, user: "named-user", skipValidate: true,
			wantShared: false, want: map[string]any{"team": "a", "evaluatedRuleName": "named"}},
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

			if tt.metadata != nil {
				assert.NotContains(t, tt.metadata, "evaluatedRuleName", "the metadata of the flag is not changed")
			}
		})
	}
}

// A scheduled flag builds the metadata of the steps that are due, once, and its answers share it.
func TestInternalFlag_ScheduledAnswersShareTheirMetadata(t *testing.T) {
	t.Parallel()

	svc := flagdef.NewService()
	flag := outcomeFlag(map[string]any{"team": "a"}, false)
	flag.Scheduled = &[]flagdef.ScheduledStep{{Date: new(clocktest.Instant().Add(-time.Hour)), Version: new("v2")}}
	require.NoError(t, flag.IsValid(svc))

	ctx := ffcontext.NewEvaluationContextBuilder("named-user").Build()
	_, first := flag.Value(fixtures.FlagKeyBare, ctx, flagdef.Context{Service: svc})
	_, second := flag.Value(fixtures.FlagKeyBare, ctx, flagdef.Context{Service: svc})

	want := map[string]any{"team": "a", "evaluatedRuleName": "named"}
	assert.Equal(t, want, first.Metadata)
	assert.Equal(t, pointerOf(first.Metadata), pointerOf(second.Metadata))
}
