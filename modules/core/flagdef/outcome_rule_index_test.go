package flagdef_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

const (
	plainUser   = "plain-user"
	defaultRule = "default rule"
)

// The rule index of an answer is the number of the rule that gave it. A validated flag builds those numbers with the
// flag, so its answers of one rule point to the same integer; a flag that was not validated gives each answer one of
// its own. Either way the index is the same.
func TestInternalFlag_AnswerRuleIndex(t *testing.T) {
	t.Parallel()

	tests := []struct {
		want         *int
		name         string
		user         string
		wantShared   bool
		skipValidate bool
	}{
		{name: "first rule", user: namedUser, want: new(0), wantShared: true},
		{name: "second rule", user: plainUser, want: new(1), wantShared: true},
		{name: defaultRule, user: segOther, want: nil, wantShared: false},
		{name: "first rule, not validated", user: namedUser, skipValidate: true, want: new(0), wantShared: false},
		{name: "second rule, not validated", user: plainUser, skipValidate: true, want: new(1), wantShared: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			svc := flagdef.NewService()
			flag := outcomeFlag(map[string]any{teamPlan: "a"}, false)

			if !tt.skipValidate {
				require.NoError(t, flag.IsValid(svc))
			}

			answer := func() flagdef.ResolutionDetails {
				ctx := ffcontext.NewEvaluationContextBuilder(tt.user).Build()
				_, res := flag.Value(fixtures.FlagKeyBare, ctx, flagdef.Context{Service: svc})

				return res
			}

			one, two := answer(), answer()
			assert.Equal(t, tt.want, one.RuleIndex)
			assert.Equal(t, tt.want, two.RuleIndex)
			assert.Equal(t, tt.wantShared, tt.want != nil && one.RuleIndex == two.RuleIndex)
		})
	}
}
