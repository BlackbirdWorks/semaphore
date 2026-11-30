package flagdef_test

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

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

			s := &flagdef.Context{Service: flagdef.NewService(),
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
