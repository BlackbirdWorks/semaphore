package flagdef_test

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
)

// TestJSONLogicArithmeticMatchesGOFF pins the answers of the JsonLogic library at the version GO Feature Flag
// pins (v3.10.2): arithmetic on a missing, boolean or non-numeric operand. The want values are what GO Feature
// Flag answers for the same rule and context (issue #760). A library upgrade must not change them unseen.
func TestJSONLogicArithmeticMatchesGOFF(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		query  string
		custom map[string]any
		want   bool
	}{
		{
			name:  "division of a missing attribute does not match",
			query: `{">":[{"/":[{"var":"opt"},0.5]},-1]}`,
			want:  false,
		},
		{
			name:   "multiplication of a non-numeric string matches",
			query:  `{"<":[{"*":[{"var":"tier"},0.5]},100]}`,
			custom: map[string]any{"tier": "vip"},
			want:   true,
		},
		{
			name:  "addition with a missing attribute does not match",
			query: `{"<":[{"+":[{"var":"missing"},0.5]},1]}`,
			want:  false,
		},
		{
			name:   "addition with a non-numeric string matches",
			query:  `{">":[{"+":[{"var":"s"},2]},1]}`,
			custom: map[string]any{"s": "vip"},
			want:   true,
		},
		{
			name:  "max with null does not match",
			query: `{"max":[null,1]}`,
			want:  false,
		},
		{
			name:  "in with a number in a list of strings matches",
			query: `{"in":[0,["a"]]}`,
			want:  true,
		},
		{
			name:   "arithmetic on numbers still matches",
			query:  `{"<":[{"*":[{"var":"n"},0.5]},100]}`,
			custom: map[string]any{"n": 10},
			want:   true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			builder := ffcontext.NewEvaluationContextBuilder("user")
			for k, v := range tt.custom {
				builder.AddCustom(k, v)
			}

			assert.Equal(t, tt.want, matches(t, flagdef.NewService(), tt.query, builder.Build()))
		})
	}
}
