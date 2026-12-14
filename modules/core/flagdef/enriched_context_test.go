package flagdef_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
	"github.com/blackbirdworks/semaphore/flagspec"
)

// the enrichment is merged in the attributes of the context and wins over them, so a targeting
// rule on "anonymous" must see the configured value (not the one of the caller's context).
func TestInternalFlag_Value_EnrichmentOverridesAnonymous(t *testing.T) {
	t.Parallel()

	tests := []struct {
		callerAnon any // nil: attribute not set by the caller
		enrichment map[string]any
		name       string
		query      string
		wantMatch  bool
	}{
		{
			name:       "nikunjy, enrichment sets anonymous",
			query:      fixtures.AnonymousEqTrue,
			enrichment: map[string]any{fixtures.Anonymous: true},
			wantMatch:  true,
		},
		{
			name:       "jsonlogic, enrichment sets anonymous",
			query:      `{"==":[{"var":"anonymous"},true]}`,
			enrichment: map[string]any{fixtures.Anonymous: true},
			wantMatch:  true,
		},
		{
			name:       "enrichment overrides an anonymous caller",
			query:      fixtures.AnonymousEqTrue,
			callerAnon: true,
			enrichment: map[string]any{fixtures.Anonymous: false},
			wantMatch:  false,
		},
		{
			name:       "enrichment without anonymous keeps the caller's",
			query:      fixtures.AnonymousEqTrue,
			callerAnon: true,
			enrichment: map[string]any{"other": 1},
			wantMatch:  true,
		},
		{
			name:       "no anonymous anywhere",
			query:      fixtures.AnonymousEqTrue,
			enrichment: map[string]any{"other": 1},
			wantMatch:  false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			targetFlag := &flagdef.InternalFlag{
				Variations: &map[string]*any{"A": new(any("a")), "B": new(any("b"))},
				Rules: &[]flagdef.Rule{{
					Query: new(tt.query), VariationResult: new("B"),
				}},
				DefaultRule: &flagdef.Rule{VariationResult: new("A")},
			}

			b := ffcontext.NewEvaluationContextBuilder(fixtures.ContextKindUser)
			if tt.callerAnon != nil {
				b = b.AddCustom(fixtures.Anonymous, tt.callerAnon)
			}

			ctx := b.Build()
			got, _ := targetFlag.Value(
				fixtures.FlagKeyBare,
				ctx,
				flagdef.Context{Service: flagdef.NewService(), EvaluationContextEnrichment: tt.enrichment},
			)

			want := "a"
			if tt.wantMatch {
				want = "b"
			}

			assert.Equal(t, want, got)
		})
	}
}

// the currentDateTime set by the evaluation context enrichment is the date of the evaluation for
// the scheduled steps and the experimentation, as it is when the caller sets it in its context.
func TestInternalFlag_Value_EnrichedCurrentDateTime(t *testing.T) {
	t.Parallel()

	now := clocktest.Instant()
	enrichmentAt := func(d time.Time) map[string]any {
		return map[string]any{
			fixtures.GoFeatureFlagOrg: map[string]any{fixtures.CurrentDateTime: d.Format(time.RFC3339Nano)},
		}
	}
	scheduled := func() *flagdef.InternalFlag {
		return &flagdef.InternalFlag{
			Variations:  &map[string]*any{"A": new(any("a")), "B": new(any("b"))},
			DefaultRule: &flagdef.Rule{VariationResult: new("A")},
			Scheduled: &[]flagdef.ScheduledStep{{
				Date:        flagspec.UTCPtr(now.Add(24 * time.Hour)),
				DefaultRule: &flagdef.Rule{VariationResult: new("B")},
			}},
		}
	}
	experimentation := func() *flagdef.InternalFlag {
		return &flagdef.InternalFlag{
			Variations:      &map[string]*any{"A": new(any("a"))},
			DefaultRule:     &flagdef.Rule{VariationResult: new("A")},
			Experimentation: &flagdef.ExperimentationRollout{End: flagspec.UTCPtr(now.Add(24 * time.Hour))},
		}
	}

	tests := []struct {
		name        string
		flag        *flagdef.InternalFlag
		enrichment  map[string]any
		callerDate  *time.Time
		wantVariant string
	}{
		{
			name: "scheduled step due at the enriched date", flag: scheduled(),
			enrichment: enrichmentAt(now.Add(7 * 24 * time.Hour)), wantVariant: "B",
		},
		{
			name: "scheduled step not due at the enriched date", flag: scheduled(),
			enrichment:  enrichmentAt(now.Add(-time.Hour)),
			callerDate:  new(now.Add(7 * 24 * time.Hour)),
			wantVariant: "A",
		},
		{
			name: "experimentation over at the enriched date", flag: experimentation(),
			enrichment: enrichmentAt(now.Add(7 * 24 * time.Hour)), wantVariant: flagdef.VariationSDKDefault,
		},
		{
			name: "experimentation running at the enriched date", flag: experimentation(),
			enrichment:  enrichmentAt(now),
			callerDate:  new(now.Add(7 * 24 * time.Hour)),
			wantVariant: "A",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx := ffcontext.NewEvaluationContextBuilder(fixtures.ContextKindUser).Build()
			if tt.callerDate != nil {
				ctx.AddCustomAttribute(fixtures.GoFeatureFlagOrg, map[string]any{
					fixtures.CurrentDateTime: tt.callerDate.Format(time.RFC3339Nano),
				})
			}

			_, d := tt.flag.Value(
				fixtures.FlagKeyBare,
				ctx,
				flagdef.Context{Service: flagdef.NewService(), EvaluationContextEnrichment: tt.enrichment},
			)
			assert.Equal(t, tt.wantVariant, d.Variant)
			// the context of the caller is not modified
			if tt.callerDate == nil {
				assert.NotContains(t, ctx.GetCustom(), fixtures.GoFeatureFlagOrg)
			}
		})
	}
}

func TestContext_AddIntoEvaluationContextEnrichment(t *testing.T) {
	t.Parallel()

	type args struct {
		value any
		key   string
	}

	tests := []struct {
		args                        args
		expected                    any
		EvaluationContextEnrichment map[string]any
		name                        string
	}{
		{
			name:                        "Add a new key to a nil map",
			EvaluationContextEnrichment: nil,
			args: args{
				key:   fixtures.AttrEnv,
				value: fixtures.EnvProd,
			},
			expected: fixtures.EnvProd,
		},
		{
			name:                        "Add a new key to an existing map",
			EvaluationContextEnrichment: map[string]any{"john": "doe"},
			args: args{
				key:   fixtures.AttrEnv,
				value: fixtures.EnvProd,
			},
			expected: fixtures.EnvProd,
		},
		{
			name:                        "Override an existing key",
			EvaluationContextEnrichment: map[string]any{fixtures.AttrEnv: "dev"},
			args: args{
				key:   fixtures.AttrEnv,
				value: fixtures.EnvProd,
			},
			expected: fixtures.EnvProd,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			s := &flagdef.Context{
				Service:                     flagdef.NewService(),
				EvaluationContextEnrichment: tt.EvaluationContextEnrichment,
			}
			s.AddIntoEvaluationContextEnrichment(tt.args.key, tt.args.value)
			assert.Equal(t, tt.expected, s.EvaluationContextEnrichment[tt.args.key])
		})
	}
}

// The maps that the query contexts recycle keep the box of the targeting key of the last context, so that the next
// conversion of the same key allocates none. The box is used only for that key: contexts of other keys, or of none,
// evaluated one after the other on the same Service, each get the answer of their own key.
func TestInternalFlag_Value_KeysEvaluatedOnOneService(t *testing.T) {
	t.Parallel()

	const (
		matching = "user-key"
		other    = "another-user"
	)

	tests := []struct {
		name         string
		keys         []string
		wantVariants []string
	}{
		{name: "one key", keys: []string{matching}, wantVariants: []string{variationB}},
		{
			name: "the same key twice", keys: []string{matching, matching},
			wantVariants: []string{variationB, variationB},
		},
		{
			name: "a key and then another", keys: []string{matching, other, matching, other},
			wantVariants: []string{variationB, variationA, variationB, variationA},
		},
		{
			name: "a key and then an empty key", keys: []string{matching, "", matching},
			wantVariants: []string{variationB, variationA, variationB},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			flag := flagdef.InternalFlag{
				Variations: &map[string]*any{variationA: new(any(true)), variationB: new(any(false))},
				Rules: &[]flagdef.Rule{
					{Name: new(fixtures.RuleOne), Query: new(keyEqUserKey), VariationResult: new(variationB)},
				},
				DefaultRule: &flagdef.Rule{VariationResult: new(variationA)},
			}

			svc := flagdef.NewService()
			variants := make([]string, 0, len(tt.keys))

			for _, key := range tt.keys {
				_, details := flag.Value(
					fixtures.FlagKeyMy, ffcontext.NewEvaluationContext(key), flagdef.Context{Service: svc},
				)

				variants = append(variants, details.Variant)
			}

			assert.Equal(t, tt.wantVariants, variants)
		})
	}
}
