package parser_test

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/rules/parser"
)

// nestedItem is {"a": {"a": ... {"a": 1}}} with depth levels of "a".
func nestedItem(depth int) map[string]any {
	var item any = 1

	for range depth {
		item = map[string]any{"a": item}
	}

	//nolint:errcheck // optional type assertion; zero value fails assertion
	m, _ := item.(map[string]any)

	return m
}

// TestProcess_AttributePaths pins the language of the attribute paths: what parses, what each path reads from the
// item and what is refused. The rows were taken from the recursive grammar rule before it became a loop, and the
// same rows pass with both.
func TestProcess_AttributePaths(t *testing.T) {
	t.Parallel()

	deep := map[string]any{"a": map[string]any{"b": map[string]any{"c": "x"}}}

	tests := []struct {
		name      string
		rule      string
		item      map[string]any
		wantLimit parser.Limit
		want      bool
		wantErr   bool
		// wantProcessErr is a rule that compiles and fails when it runs, because a segment is not a map.
		wantProcessErr bool
	}{
		{name: "one segment", rule: "a eq 1", item: map[string]any{"a": 1}, want: true},
		{name: "one segment present", rule: "a pr", item: map[string]any{"a": 1}, want: true},
		{name: "one segment absent", rule: "b pr", item: map[string]any{"a": 1}},
		{name: "two segments", rule: "a.b eq 2", item: map[string]any{"a": map[string]any{"b": 2}}, want: true},
		{name: "three segments", rule: `a.b.c eq "x"`, item: deep, want: true},
		{name: "three segments present", rule: `a.b.c ne "y"`, item: deep, want: true},
		{name: "three segments, one is absent", rule: "a.x.c pr", item: deep},
		{name: "last segment absent", rule: "a.b.x pr", item: deep},
		{name: "segment that is not a map", rule: "a.b.c.d pr", item: deep, wantProcessErr: true},
		{name: "first segment absent", rule: "z.b pr", item: deep},
		{
			name: "chars of a name",
			rule: "a-b.c_d:e1 eq 3",
			item: map[string]any{"a-b": map[string]any{"c_d:e1": 3}},
			want: true,
		},
		{
			name: "upper case name",
			rule: "Plan.Tier eq 4",
			item: map[string]any{"Plan": map[string]any{"Tier": 4}},
			want: true,
		},
		{name: "path under not", rule: "not (a.b eq 2)", item: map[string]any{"a": map[string]any{"b": 3}}, want: true},
		{
			name: "two paths",
			rule: "a.b eq 2 and c.d eq 5",
			item: map[string]any{"a": map[string]any{"b": 2}, "c": map[string]any{"d": 5}},
			want: true,
		},
		{name: "32 segments", rule: pathRule(parser.MaxPathDepth), item: nestedItem(parser.MaxPathDepth), want: true},
		{name: "32 segments present", rule: strings.Repeat("a.", 31) + "a pr", item: nestedItem(32), want: true},
		{name: "32 segments, item too shallow", rule: pathRule(32), item: nestedItem(31), wantProcessErr: true},
		{
			name:      "33 segments",
			rule:      pathRule(parser.MaxPathDepth + 1),
			item:      nestedItem(33),
			wantErr:   true,
			wantLimit: parser.LimitPath,
		},
		{
			name:      "2,000 segments",
			rule:      pathRule(2000),
			item:      nestedItem(32),
			wantErr:   true,
			wantLimit: parser.LimitPath,
		},
		{name: "empty segment", rule: "a..b eq 1", wantErr: true},
		{name: "trailing dot", rule: "a. eq 1", wantErr: true},
		{name: "trailing dot with pr", rule: "a. pr", wantErr: true},
		{name: "leading dot", rule: ".a eq 1", wantErr: true},
		{name: "only a dot", rule: ". pr", wantErr: true},
		{name: "segment starts with a digit", rule: "a.1b eq 1", wantErr: true},
		{name: "segment is a number", rule: "a.1 eq 1", wantErr: true},
		{name: "unicode name", rule: "é.a eq 1", wantErr: true},
		{name: "unicode segment", rule: "a.é eq 1", wantErr: true},
		{name: "quoted segment", rule: `a."b" eq 1`, wantErr: true},
		{name: "index segment", rule: "a[0] eq 1", wantErr: true},
		{name: "blank around the dot", rule: "a . b eq 1", wantErr: true},
		{name: "dot before an operator", rule: "a.eq 1", wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			eval, err := parser.NewEvaluator(tt.rule)
			if tt.wantErr {
				require.Error(t, err)
				assert.Nil(t, eval)

				if tt.wantLimit != "" {
					var limitErr *parser.LimitError

					require.ErrorAs(t, err, &limitErr)
					assert.Equal(t, tt.wantLimit, limitErr.Limit)
				} else {
					require.NotErrorIs(t, err, parser.ErrQueryLimit)
				}

				return
			}

			require.NoError(t, err)

			got, err := eval.Process(tt.item)
			if tt.wantProcessErr {
				require.Error(t, err)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}
