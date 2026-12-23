package parser_test

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/rules/parser"
)

func TestInlineSegments(t *testing.T) {
	t.Parallel()

	type call struct{ name, attribute string }

	type want struct {
		rule  string
		err   string
		calls []call
	}

	replaceWithList := func(name, attribute string) (string, error) {
		return attribute + ` in ["` + name + `-member"]`, nil
	}

	tests := []struct {
		name    string
		rule    string
		replace func(name, attribute string) (string, error)
		want    want
	}{
		{
			name: "a rule without the keyword is returned as it is", rule: `age gt 3`,
			replace: replaceWithList, want: want{rule: `age gt 3`},
		},
		{
			name: "the keyword inside a plain comparison is not a term", rule: ruleSegmentX,
			replace: replaceWithList, want: want{rule: ruleSegmentX},
		},
		{
			name: "one term is replaced and wrapped in parentheses", rule: ruleSegmentS,
			replace: replaceWithList,
			want: want{
				rule:  `(targetingKey in ["s-member"])`,
				calls: []call{{name: "s", attribute: attrTargetingKey}},
			},
		},
		{
			name: "the replacement keeps its place under not", rule: ruleSegmentNotS,
			replace: replaceWithList,
			want: want{
				rule:  `not ((targetingKey in ["s-member"]))`,
				calls: []call{{name: "s", attribute: attrTargetingKey}},
			},
		},
		{
			name: "two terms are replaced in order and the rest is kept", rule: ruleSegmentAorB + ` and age gt 3`,
			replace: replaceWithList,
			want: want{
				rule:  `(targetingKey in ["a-member"]) or (email in ["b-member"]) and age gt 3`,
				calls: []call{{name: "a", attribute: attrTargetingKey}, {name: "b", attribute: attrEmail}},
			},
		},
		{
			name: "a nested attribute path reaches the replace function", rule: `user.email in segment("s")`,
			replace: replaceWithList,
			want: want{
				rule:  `(user.email in ["s-member"])`,
				calls: []call{{name: "s", attribute: "user.email"}},
			},
		},
		{
			name: "runs of blanks are normalised the way the parser does", rule: "age  gt   3  and\t" + ruleSegmentS,
			replace: replaceWithList,
			want: want{
				rule:  `age gt 3 and (targetingKey in ["s-member"])`,
				calls: []call{{name: "s", attribute: attrTargetingKey}},
			},
		},
		{
			name: "a refusal of the replace function is returned", rule: ruleSegmentS,
			replace: func(string, string) (string, error) {
				return "", parser.ErrInlineRefused
			},
			want: want{err: "the segment cannot be inlined", calls: []call{{name: "s", attribute: attrTargetingKey}}},
		},
		{
			name: "a segment term that is not valid is a segment error", rule: `targetingKey in segment(s)`,
			replace: replaceWithList, want: want{err: errNotLiteral},
		},
		{
			name: "a rule that does not parse is refused", rule: ruleSegmentS + ` and`,
			replace: replaceWithList, want: want{err: "mismatched input"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var calls []call

			got, err := parser.InlineSegments(tt.rule, func(name, attribute string) (string, error) {
				calls = append(calls, call{name: name, attribute: attribute})

				return tt.replace(name, attribute)
			})

			if tt.want.err != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tt.want.err)
				assert.Equal(t, tt.rule, got, "the original rule comes back with the error")
				assert.Equal(t, tt.want.calls, calls)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, want{rule: tt.want.rule, calls: tt.want.calls}, want{rule: got, calls: calls})
		})
	}
}

func TestInlineSegmentsRefusalKeepsTheSentinel(t *testing.T) {
	t.Parallel()

	_, err := parser.InlineSegments(ruleSegmentS, func(string, string) (string, error) {
		return "", parser.ErrInlineRefused
	})

	assert.ErrorIs(t, err, parser.ErrInlineRefused)
}

func TestInlineSegments_RejectsOversizedRule(t *testing.T) {
	t.Parallel()

	oversized := strings.Repeat("a", parser.MaxQueryBytes+1)
	called := false

	got, err := parser.InlineSegments(oversized, func(string, string) (string, error) {
		called = true

		return "", nil
	})

	require.ErrorIs(t, err, parser.ErrQueryLimit)
	assert.False(t, called)
	assert.Len(t, got, len(oversized))
}
