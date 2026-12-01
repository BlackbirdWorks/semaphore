package parser_test

import (
	"runtime"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/rules/parser"
)

const (
	tokenRecognition = "token recognition error"
	bytesMark        = "bytes)"
	// deep is how deep a hostile query recurses through a rule of the grammar.
	deep = 1_000_000
	// hostileSegments is the segments of the long paths of the hostile queries.
	hostileSegments = 100_000
)

// repeatToLimit repeats unit up to deep times, and fewer when the text would pass the length limit: the length is
// refused first then, which hides the rule that the row tests.
func repeatToLimit(unit string) string {
	return strings.Repeat(unit, min(deep, parser.MaxQueryBytes/len(unit)))
}

// hostileRules are the queries that went around the pre-scan of the text: it did not agree with the lexer, which
// dropped the byte that it did not know and went on. Each is refused at once, with the error of the lexer or the
// limit that the lexer's own tokens reach.
func hostileRules() []struct {
	name       string
	rule       string
	wantLimit  parser.Limit
	wantSyntax bool
} {
	return []struct {
		name       string
		rule       string
		wantLimit  parser.Limit
		wantSyntax bool
	}{
		{
			name:       "underscore prefixed path, 4,000 segments",
			rule:       "_" + strings.Repeat("a.", 4000) + "a pr",
			wantSyntax: true,
		},
		{
			name:       "underscore prefixed path, 100,000 segments",
			rule:       "_" + strings.Repeat("a.", hostileSegments) + "a pr",
			wantSyntax: true,
		},
		{
			name:       "colon prefixed path, 4,000 segments",
			rule:       ":" + strings.Repeat("a.", 4000) + "a pr",
			wantSyntax: true,
		},
		{
			name:       "colon prefixed path, 100,000 segments",
			rule:       ":" + strings.Repeat("a.", hostileSegments) + "a pr",
			wantSyntax: true,
		},
		{
			name: "dot prefixed path, 4,000 segments", rule: "." + strings.Repeat("a.", 4000) + "a pr",
			wantLimit: parser.LimitPath,
		},
		{
			name: "dot prefixed path, 100,000 segments", rule: "." + strings.Repeat("a.", hostileSegments) + "a pr",
			wantLimit: parser.LimitPath,
		},
		{
			name: "hyphen prefixed path, 4,000 segments", rule: "-" + strings.Repeat("a.", 4000) + "a pr",
			wantLimit: parser.LimitPath,
		},
		{
			name: "hyphen prefixed path, 100,000 segments", rule: "-" + strings.Repeat("a.", hostileSegments) + "a pr",
			wantLimit: parser.LimitPath,
		},
		{
			name: "digit prefixed path, 4,000 segments", rule: "1" + strings.Repeat("a.", 4000) + "a pr",
			wantLimit: parser.LimitPath,
		},
		{
			name: "digit prefixed path, 100,000 segments", rule: "1" + strings.Repeat("a.", hostileSegments) + "a pr",
			wantLimit: parser.LimitPath,
		},
		{
			name: "a junk byte between paths of 30 segments", wantSyntax: true,
			rule: strings.Repeat(strings.Repeat("a.", 30)+"$", 260) + "a pr",
		},
		{name: "8 MiB of underscores", rule: strings.Repeat("_", parser.MaxQueryBytes), wantSyntax: true},
		{name: "8 MiB of colons", rule: strings.Repeat(":", parser.MaxQueryBytes), wantSyntax: true},
		{name: "8 MiB of dots", rule: strings.Repeat(".", parser.MaxQueryBytes), wantLimit: parser.LimitTokens},
		{name: "8 MiB of dollars", rule: strings.Repeat("$", parser.MaxQueryBytes), wantSyntax: true},
		{
			name: "8 MiB of line feeds between words", rule: "a" + strings.Repeat("\n", parser.MaxQueryBytes-2) + "b",
			wantLimit: parser.LimitTokens,
		},
		{
			name: "hyphen run of 600,000 in a list", rule: "a in [" + strings.Repeat("1-", 600_000) + "1]",
			wantLimit: parser.LimitElements,
		},
		{
			name: "hyphen run in a value", rule: "a eq " + strings.Repeat("1-", parser.MaxQueryBytes/2-4) + "1",
			wantLimit: parser.LimitTokens,
		},
		{
			name:      "number runs of dots",
			rule:      "a eq " + strings.Repeat("1.", parser.MaxQueryBytes/2-4) + "1",
			wantLimit: parser.LimitTokens,
		},
		{
			name: "unterminated string of 8 MiB", rule: `a eq "` + strings.Repeat("x", parser.MaxQueryBytes-8),
			wantSyntax: true,
		},
		{
			name: "strings in a row", rule: strings.Repeat(`"a `, parser.MaxQueryBytes/3),
			wantLimit: parser.LimitTokens,
		},
	}
}

// TestNewEvaluator_HostileQueries checks that a query that went around the scan of the text is refused, with the
// kind of error that the row names.
func TestNewEvaluator_HostileQueries(t *testing.T) {
	t.Parallel()

	for _, tt := range hostileRules() {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			eval, err := parser.NewEvaluator(tt.rule)

			require.Error(t, err)
			assert.Nil(t, eval)

			if tt.wantSyntax {
				require.NotErrorIs(t, err, parser.ErrQueryLimit)
				require.ErrorContains(t, err, "invalid rule")

				return
			}

			var limitErr *parser.LimitError

			require.ErrorAs(t, err, &limitErr)
			assert.Equal(t, tt.wantLimit, limitErr.Limit)
		})
	}
}

// TestNewEvaluator_HostileQueriesAllocationsBudget checks the cost of a refused query by its allocations, which do not
// depend on the machine: a query that is refused at its first bad byte or over a limit allocates for the tokens read
// until then and no more, whatever its length.
//
//nolint:paralleltest // the runtime counts the allocations of the whole process, parallel tests included
func TestNewEvaluator_HostileQueriesAllocationsBudget(t *testing.T) {
	const (
		// maxAllocsForTokenLimit is the budget of a query that reads MaxTokens tokens before it is refused: two
		// allocations for each token, and the growth of the token buffer.
		maxAllocsForTokenLimit = 4 * parser.MaxTokens
		// maxAllocsForListLimit is the same for the elements of a list: two tokens for each element.
		maxAllocsForListLimit = 4 * parser.MaxListElements
		maxAllocsEarly        = 5_000
	)

	for _, tt := range hostileRules() {
		budget := maxAllocsEarly

		if tt.wantLimit == parser.LimitTokens {
			budget = maxAllocsForTokenLimit
		}

		if tt.wantLimit == parser.LimitElements {
			budget = 2 * maxAllocsForListLimit
		}

		var before, after runtime.MemStats

		runtime.GC()
		runtime.ReadMemStats(&before)

		_, err := parser.NewEvaluator(tt.rule)

		runtime.ReadMemStats(&after)
		require.Error(t, err, tt.name)

		allocs := after.Mallocs - before.Mallocs
		t.Logf("%-50s %8d allocations, %6.2f MiB", tt.name, allocs, float64(after.TotalAlloc-before.TotalAlloc)/(1<<20))
		assert.LessOrEqual(t, int(allocs), budget, tt.name)
	}
}

// TestNewEvaluator_RecursiveRules lists the rules of the grammar that recurse, and for each an input that recurses
// 1,000,000 deep through it, with and without parentheses (fewer times when the text would pass the length limit).
// The query is refused before the parser runs: nothing recurses, so there is no stack overflow, which the Go runtime
// cannot recover.
//
//	query (parenExp)         bounded by the nesting limit: each level is a "(" token
//	query (logicalExp)       the operands of "and" and "or" are a loop in the parser, and a deep tree needs a "(" for
//	                         each level: the nesting limit; a flat chain is bounded by the token limit
//	attrPath and subAttr     the path limit: the longest chain of attribute names joined by "."
//	subListOfInts            the list element limit: each element is two tokens
//	subListOfDoubles         the same
//	subListOfStrings         the same
func TestNewEvaluator_RecursiveRules(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		rule      string
		wantLimit parser.Limit
	}{
		{name: "parenExp", rule: repeatToLimit("(") + aEqOne, wantLimit: parser.LimitNesting},
		{name: "parenExp with not", rule: repeatToLimit("not (") + aEqOne, wantLimit: parser.LimitNesting},
		{name: "parenExp with blanks", rule: repeatToLimit("( ") + aEqOne, wantLimit: parser.LimitNesting},
		{
			name:      "logicalExp without parentheses",
			rule:      repeatToLimit("a pr and ") + "a pr",
			wantLimit: parser.LimitTokens,
		},
		{
			name:      "logicalExp with parentheses",
			rule:      repeatToLimit("(a pr and ") + "a pr",
			wantLimit: parser.LimitNesting,
		},
		{name: "attrPath without parentheses", rule: repeatToLimit("a.") + "a pr", wantLimit: parser.LimitPath},
		{name: "attrPath with parentheses", rule: repeatToLimit("(a.") + "a pr", wantLimit: parser.LimitNesting},
		{name: "subAttr after not", rule: repeatToLimit("not (a.") + "a pr", wantLimit: parser.LimitNesting},
		{
			name:      "subListOfInts without parentheses",
			rule:      "a in [" + repeatToLimit("1,") + "1]",
			wantLimit: parser.LimitElements,
		},
		{
			name:      "subListOfInts with parentheses",
			rule:      repeatToLimit("(a in [1,") + "1]",
			wantLimit: parser.LimitNesting,
		},
		{
			name: "subListOfDoubles without parentheses", rule: "a in [" + repeatToLimit("1.5,") + "1.5]",
			wantLimit: parser.LimitElements,
		},
		{
			name:      "subListOfDoubles with parentheses",
			rule:      repeatToLimit("(a in [1.5,") + "1.5]",
			wantLimit: parser.LimitNesting,
		},
		{
			name: "subListOfStrings without parentheses", rule: `a in [` + repeatToLimit(`"a",`) + `"a"]`,
			wantLimit: parser.LimitElements,
		},
		{
			name:      "subListOfStrings with parentheses",
			rule:      repeatToLimit(`(a in ["a",`) + `"a"]`,
			wantLimit: parser.LimitNesting,
		},
		{name: "brackets inside brackets", rule: "a in " + repeatToLimit("["), wantLimit: parser.LimitNesting},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			eval, err := parser.NewEvaluator(tt.rule)

			require.ErrorIs(t, err, parser.ErrQueryLimit)
			assert.Nil(t, eval)

			var limitErr *parser.LimitError

			require.ErrorAs(t, err, &limitErr)
			assert.Equal(t, tt.wantLimit, limitErr.Limit)
		})
	}
}

// TestNewEvaluator_SyntaxErrorsAreBounded checks that the error of a syntax error is short whatever the query and
// shows the position, and that a short query is quoted whole.
func TestNewEvaluator_SyntaxErrorsAreBounded(t *testing.T) {
	t.Parallel()

	const maxSyntaxErrorLen = 400

	long := strings.Repeat("a eq 1 and ", 5000)

	tests := []struct {
		name string
		rule string
		// wantContains are the parts that the error must have
		wantContains []string
	}{
		{
			name: "short rule is quoted whole", rule: `a eq 1 $`,
			wantContains: []string{`invalid rule "a eq 1 $"`, "line 1:7", tokenRecognition},
		},
		{
			name: "error at the end of a long rule", rule: long + "a eq $",
			wantContains: []string{bytesMark, "line 1:", tokenRecognition, `eq `},
		},
		{
			name: "error in the middle of a long rule", rule: long + "a eq or " + "or " + long,
			wantContains: []string{bytesMark, "line 1:", "and"},
		},
		{
			name: "error on a later line", rule: strings.Repeat("a eq 1 and\n", 1000) + "b eq $",
			wantContains: []string{"line 1001:", tokenRecognition},
		},
		{
			name: "multi-byte characters before the error", rule: strings.Repeat("a eq \"é\" and ", 1000) + "b eq $",
			wantContains: []string{bytesMark, tokenRecognition},
		},
		{
			name: "unexpected input that is a huge string", rule: aEqOne + " " + `"` + strings.Repeat("x", 1<<20) + `"`,
			wantContains: []string{"unexpected input", "..."},
		},
		{
			name: "mismatched input that is a huge string", rule: `a eq "` + strings.Repeat("x", 1<<20) + `" and`,
			wantContains: []string{"invalid rule"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, err := parser.NewEvaluator(tt.rule)

			require.Error(t, err)
			require.NotErrorIs(t, err, parser.ErrQueryLimit)
			require.Less(t, len(err.Error()), maxSyntaxErrorLen)

			for _, part := range tt.wantContains {
				assert.Contains(t, err.Error(), part)
			}
		})
	}
}

// TestNewEvaluator_ReportsTheFirstError checks that the error is the first one, in the text order of the lexer and of
// the parser, and that it is a single error: nothing is collected after it.
func TestNewEvaluator_ReportsTheFirstError(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		rule    string
		want    string
		wantNot string
	}{
		{name: "lexer error", rule: `a eq 1 && b eq 2`, want: "line 1:7 token recognition error at: '&'", wantNot: ";"},
		{name: "two lexer errors", rule: `a eq 1 && & b`, want: "line 1:7", wantNot: "line 1:8"},
		{
			name:    "parser error",
			rule:    `a eq 1 or ` + `or b eq 2`,
			want:    "line 1:10 extraneous input 'or'",
			wantNot: "; ",
		},
		{name: "missing token", rule: `not a eq 1`, want: "line 1:4 missing '(' at 'a'", wantNot: "; "},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, err := parser.NewEvaluator(tt.rule)

			require.Error(t, err)
			require.ErrorContains(t, err, tt.want)
			assert.NotContains(t, err.Error(), tt.wantNot)
		})
	}
}
