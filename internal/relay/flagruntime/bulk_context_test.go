package flagruntime_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/flagstate"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
)

const (
	typedFlag  = "typed-flag"
	userAttr   = "user"
	notAMember = "not a member"
	bobKey     = "bob"
)

// A bulk request prepares the context once (enrichment merged, attribute map built) and shares it by all its flags:
// every flag must answer as it does when it is evaluated alone, with rules, enrichment and dynamic segments.
func TestEvaluator_BulkEqualsEachFlagAlone(t *testing.T) {
	t.Parallel()

	source := segmenttest.NewMemorySource(map[string][]string{audienceSegmentName: {memberAlice}})
	builder := viewBuilder(t, &memBinder{source: source})
	built, err := builder.Build(t.Context(), viewContent(t, lookupDoc))
	require.NoError(t, err)

	builder.Commit(built)

	set := built.Runtime.FlagSets["a"]

	tests := []struct {
		enrichment map[string]any
		ctx        ffcontext.Context
		name       string
		// wantOn names a flag that must be "on" for the row: the row shows what the shared context carries
		wantOn string
	}{
		{name: "member by the targeting key", ctx: ffcontext.NewEvaluationContext(memberAlice), wantOn: audienceFlag},
		{name: notAMember, ctx: ffcontext.NewEvaluationContext(bobKey), wantOn: plainFlagName},
		{name: "nil context", ctx: nil, wantOn: plainFlagName},
		{
			name:       "member by an attribute of the enrichment",
			ctx:        ffcontext.NewEvaluationContext(bobKey),
			enrichment: map[string]any{userAttr: map[string]any{"id": memberAlice}},
			wantOn:     typedFlag,
		},
		{
			name: "enrichment wins over the request",
			ctx: ffcontext.NewEvaluationContextBuilder(bobKey).
				AddCustom(userAttr, map[string]any{"id": bobKey}).Build(),
			enrichment: map[string]any{userAttr: map[string]any{"id": memberAlice}},
			wantOn:     typedFlag,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			eval := flagruntime.NewEvaluator(newService(t), &flagruntime.EvaluatorConfig{
				EvaluationContextEnrichment: tt.enrichment,
				FlagSetEnrichment:           nil,
				TrackEvent:                  nil,
				Environment:                 "",
				DisableSemaphoreMetadata:    false,
			})

			all := eval.AllFlagsState(t.Context(), set, tt.ctx)
			require.True(t, all.IsValid())

			each := &stateCollector{}
			eval.EachFlagState(t.Context(), set, tt.ctx, nil, each)

			flags := all.GetFlags()
			require.NotEmpty(t, flags)
			assert.Len(t, each.states, len(flags))

			for key, got := range flags {
				want, wantErr := eval.RawVariation(t.Context(), set, key, tt.ctx, nil)
				require.NoError(t, wantErr, key)

				assert.Equal(t, want.Value, got.Value, key)
				assert.Equal(t, want.VariationType, got.VariationType, key)
				assert.Equal(t, want.Reason, got.Reason, key)
				assert.Equal(t, want.ErrorCode, got.ErrorCode, key)
				wantEach := each.states[key]
				assertSameState(t, key, got, &wantEach)
			}

			assert.Equal(t, true, flags[tt.wantOn].Value, tt.wantOn)
		})
	}
}

func assertSameState(t *testing.T, key string, want, got *flagstate.FlagState) {
	t.Helper()

	assert.Equal(t, want.Value, got.Value, key)
	assert.Equal(t, want.VariationType, got.VariationType, key)
	assert.Equal(t, want.Reason, got.Reason, key)
	assert.Equal(t, want.Metadata, got.Metadata, key)
}
