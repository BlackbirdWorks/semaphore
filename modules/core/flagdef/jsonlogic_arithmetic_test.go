package flagdef_test

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
)

// TestJSONLogicArithmeticOnMissingOperands holds the answers of the JsonLogic library that this tree ships (v3.12.1, the
// version the main branch of GO Feature Flag uses; its latest release pins the older v3.10.2, which answers some of
// these rules differently, see UPSTREAM.md): arithmetic on a missing or non-numeric operand, and `in` with a number
// in a list of strings (issue #760). A library upgrade must not change them unseen.
func TestJSONLogicArithmeticOnMissingOperands(t *testing.T) {
	t.Parallel()

	tests := []struct {
		custom map[string]any
		name   string
		query  string
		want   bool
	}{
		{
			name:  "division of a missing attribute matches",
			query: `{">":[{"/":[{"var":"opt"},0.5]},-1]}`,
			want:  true,
		},
		{
			name:   "multiplication of a non-numeric string does not match",
			query:  `{"<":[{"*":[{"var":"tier"},0.5]},100]}`,
			custom: map[string]any{"tier": "vip"},
			want:   false,
		},
		{
			name:  "addition with a missing attribute matches",
			query: `{"<":[{"+":[{"var":"missing"},0.5]},1]}`,
			want:  true,
		},
		{
			name:   "addition with a non-numeric string does not match",
			query:  `{">":[{"+":[{"var":"s"},2]},1]}`,
			custom: map[string]any{"s": "vip"},
			want:   false,
		},
		{
			name:  "max with null matches",
			query: `{"max":[null,1]}`,
			want:  true,
		},
		{
			name:  "in with a number in a list of strings does not match",
			query: `{"in":[0,["a"]]}`,
			want:  false,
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
