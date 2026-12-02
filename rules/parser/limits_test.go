package parser_test

import (
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/rules/parser"
)

const (
	aEqOne = "a eq 1"
	// termsAtTokenLimit is the most terms of termsRule that fit in MaxTokens: a term is 8 tokens (the blanks are
	// tokens), and the last one has no "or" and its blank after it.
	termsAtTokenLimit = (parser.MaxTokens + 3) / 8
)

// parenNest wraps the term "a eq 1" in depth pairs of parentheses.
func parenNest(depth int) string {
	return strings.Repeat("(", depth) + aEqOne + strings.Repeat(")", depth)
}

// termsRule joins n terms with "or": 8n-3 tokens.
func termsRule(n int) string {
	return strings.Repeat(aEqOne+" or ", n-1) + aEqOne
}

// intListRule is a rule with a list of n ints that are all equal: the cheapest list to write and the worst one for a
// hash set that does not skip duplicates.
func intListRule(n int) string {
	return "a in [" + strings.Repeat("1,", n-1) + "1]"
}

// listsRule joins lists of ints, one list for each count, with "or".
func listsRule(counts ...int) string {
	terms := make([]string, len(counts))
	for i, n := range counts {
		terms[i] = intListRule(n)
	}

	return strings.Join(terms, " or ")
}

func pathRule(segments int) string {
	return strings.Repeat("a.", segments-1) + "a eq 1"
}

// TestNewEvaluator_Limits checks that a query over a limit is refused before the parser runs, that one at the
// limit compiles, and that what the lexer reads as a string literal does not count. A refused query is a
// [parser.LimitError] and not a syntax error, also when the text is not valid: the parser would report a syntax
// error for it.
func TestNewEvaluator_Limits(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		rule string
		// wantLimit is the limit that refuses the rule, "" when the rule must not be refused by a limit.
		wantLimit parser.Limit
		wantValue int
		wantMax   int
		// wantSyntax is true for a rule that the parser refuses (it is not a limit error).
		wantSyntax bool
	}{
		{name: "depth at the limit", rule: parenNest(parser.MaxNestingDepth)},
		{
			name: "depth over the limit", rule: parenNest(parser.MaxNestingDepth + 1),
			wantLimit: parser.LimitNesting, wantValue: parser.MaxNestingDepth + 1, wantMax: parser.MaxNestingDepth,
		},
		{
			name: "depth over the limit, not valid", rule: strings.Repeat("(", 2000),
			wantLimit: parser.LimitNesting, wantValue: parser.MaxNestingDepth + 1, wantMax: parser.MaxNestingDepth,
		},
		{
			name:      "depth of brackets and parentheses add up",
			rule:      strings.Repeat("(", parser.MaxNestingDepth) + strings.Repeat("[", 5),
			wantLimit: parser.LimitNesting, wantValue: parser.MaxNestingDepth + 1, wantMax: parser.MaxNestingDepth,
		},
		{
			name: "depth of not (", rule: strings.Repeat("not (", parser.MaxNestingDepth+1),
			wantLimit: parser.LimitNesting, wantValue: parser.MaxNestingDepth + 1, wantMax: parser.MaxNestingDepth,
		},
		{name: "closers without openers are the parser's", rule: strings.Repeat(")", 5000), wantSyntax: true},
		{name: "closed groups do not add up", rule: strings.Repeat("(a eq 1) and ", 300) + aEqOne},
		{name: "path at the limit", rule: pathRule(parser.MaxPathDepth)},
		{
			name: "path over the limit", rule: pathRule(parser.MaxPathDepth + 1),
			wantLimit: parser.LimitPath, wantValue: parser.MaxPathDepth + 1, wantMax: parser.MaxPathDepth,
		},
		{
			name: "path over the limit, not valid", rule: strings.Repeat("a.", 5000),
			wantLimit: parser.LimitPath, wantValue: parser.MaxPathDepth + 1, wantMax: parser.MaxPathDepth,
		},
		{name: "a version is not a path", rule: "a eq " + strings.Repeat("1.", 100) + "1", wantSyntax: true},
		{name: "terms at the limit", rule: termsRule(termsAtTokenLimit)},
		{
			name: "terms over the limit", rule: termsRule(termsAtTokenLimit + 1),
			wantLimit: parser.LimitTokens, wantValue: parser.MaxTokens + 1, wantMax: parser.MaxTokens,
		},
		{name: "list at the limit", rule: intListRule(parser.MaxListElements)},
		{
			name: "two lists add up to the limit", rule: listsRule(parser.MaxListElements/2, parser.MaxListElements/2),
		},
		{
			name:      "two lists over the limit by one",
			rule:      listsRule(parser.MaxListElements/2+1, parser.MaxListElements/2),
			wantLimit: parser.LimitElements, wantValue: parser.MaxListElements + 1, wantMax: parser.MaxListElements,
		},
		{
			name: "two lists of odd sizes over the limit by one", rule: listsRule(250_001, 250_000),
			wantLimit: parser.LimitElements, wantValue: parser.MaxListElements + 1, wantMax: parser.MaxListElements,
		},
		{name: "three lists at the limit", rule: listsRule(200_000, 200_000, 100_000)},
		{
			name: "three lists over the limit by one", rule: listsRule(200_000, 200_000, 100_001),
			wantLimit: parser.LimitElements, wantValue: parser.MaxListElements + 1, wantMax: parser.MaxListElements,
		},
		{
			name:      "malformed list of junk tokens is bounded",
			rule:      "a in [" + strings.Repeat("eq ", 500_000),
			wantLimit: parser.LimitElements, wantValue: parser.MaxListElements + 1, wantMax: parser.MaxListElements,
		},
		{
			name: "list over the limit", rule: intListRule(parser.MaxListElements + 1),
			wantLimit: parser.LimitElements, wantValue: parser.MaxListElements + 1, wantMax: parser.MaxListElements,
		},
		{
			name:      "commas count as list elements",
			rule:      "a in [" + strings.Repeat(",", 2*parser.MaxListElements+1) + "]",
			wantLimit: parser.LimitElements,
			wantValue: parser.MaxListElements + 1,
			wantMax:   parser.MaxListElements,
		},
		{
			name:      "hyphens in a run count as tokens",
			rule:      "a eq " + strings.Repeat("1-", parser.MaxTokens) + "1",
			wantLimit: parser.LimitTokens, wantValue: parser.MaxTokens + 1, wantMax: parser.MaxTokens,
		},
		{
			name:      "hyphens in a list count as elements",
			rule:      "a in [" + strings.Repeat("1-", 2*parser.MaxListElements) + "1]",
			wantLimit: parser.LimitElements, wantValue: parser.MaxListElements + 1, wantMax: parser.MaxListElements,
		},
		{
			name: "length over the limit", rule: aEqOne + strings.Repeat(" ", parser.MaxQueryBytes),
			wantLimit: parser.LimitBytes, wantValue: parser.MaxQueryBytes + len(aEqOne), wantMax: parser.MaxQueryBytes,
		},
		{name: "length at the limit", rule: aEqOne + strings.Repeat(" ", parser.MaxQueryBytes-len(aEqOne))},
		{
			name: "brackets and dots in a string are text",
			rule: `a eq "` + strings.Repeat("([.,", 5000) + `"`,
		},
		{
			name: "escaped quote stays in the string",
			rule: `a eq "\"` + strings.Repeat("(", 500) + `"`,
		},
		{
			name:      "escaped backslash ends the string at the next quote",
			rule:      `a eq "\\" ` + strings.Repeat("(", 500),
			wantLimit: parser.LimitNesting, wantValue: parser.MaxNestingDepth + 1, wantMax: parser.MaxNestingDepth,
		},
		{
			name: "unicode escape stays in the string",
			rule: `a eq "é` + strings.Repeat("(", 500) + `"`,
		},
		{
			name:       "a bad escape is a lexer error: nothing after it is read",
			rule:       `a eq "\q ` + strings.Repeat("(", 500) + `"`,
			wantSyntax: true,
		},
		{
			name:       "a bad unicode escape is a lexer error",
			rule:       `a eq "\u12G4 ` + strings.Repeat("(", 500) + `"`,
			wantSyntax: true,
		},
		{
			name: "a short unicode escape at the end", rule: `a eq "\u12`, wantSyntax: true,
		},
		{name: "a backslash at the end", rule: `a eq "\`, wantSyntax: true},
		{
			name: "unterminated string hides what follows: the lexer reads text",
			rule: `a eq "` + strings.Repeat("(", 500), wantSyntax: true,
		},
		{
			name:       "single quote is a lexer error",
			rule:       `a eq '` + strings.Repeat("(", 500) + `'`,
			wantSyntax: true,
		},
		{
			name:       "a multi-byte rune outside a string is a lexer error",
			rule:       "é eq \"ü\" " + strings.Repeat("(", 500),
			wantSyntax: true,
		},
		{
			name: "multi-byte runes in a string", rule: `a eq "` + strings.Repeat("é(", 500) + `"`,
		},
		{
			name: "a lone surrogate and NUL bytes", rule: "a eq \"\xed\xa0\x80\x00\"" + strings.Repeat("(", 500),
			wantLimit: parser.LimitNesting, wantValue: parser.MaxNestingDepth + 1, wantMax: parser.MaxNestingDepth,
		},
		{name: "empty rule", rule: "", wantSyntax: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			eval, err := parser.NewEvaluator(tt.rule)

			if tt.wantLimit != "" {
				require.ErrorIs(t, err, parser.ErrQueryLimit)

				var limitErr *parser.LimitError

				require.ErrorAs(t, err, &limitErr)
				assert.Equal(t, tt.wantLimit, limitErr.Limit)
				assert.Equal(t, tt.wantValue, limitErr.Value)
				assert.Equal(t, tt.wantMax, limitErr.Max)
				assert.Nil(t, eval)
				// the text names the limit and the value and never quotes the query
				assert.Contains(t, err.Error(), string(tt.wantLimit))
				assert.Contains(t, err.Error(), strconv.Itoa(tt.wantValue))
				assert.Less(t, len(err.Error()), 200)

				return
			}

			if tt.wantSyntax {
				require.Error(t, err)
				assert.NotErrorIs(t, err, parser.ErrQueryLimit)

				return
			}

			require.NoError(t, err)
			require.NotNil(t, eval)
		})
	}
}

// TestNewEvaluator_LimitsDeepestRule runs the deepest accepted query on a goroutine of its own, which starts with the
// smallest Go stack: a query at the nesting limit parses and evaluates, so the limit is below the point where the
// parser needs more stack than the runtime gives (a stack overflow is fatal and cannot be recovered).
func TestNewEvaluator_LimitsDeepestRule(t *testing.T) {
	t.Parallel()

	type result struct {
		err   error
		match bool
	}

	done := make(chan result)

	go func() {
		eval, err := parser.NewEvaluator("not " + parenNest(parser.MaxNestingDepth))
		if err != nil {
			done <- result{err: err}

			return
		}

		match, err := eval.Process(map[string]any{"a": 1})
		done <- result{match: match, err: err}
	}()

	got := <-done

	require.NoError(t, got.err)
	assert.False(t, got.match, "not (a eq 1) with a = 1")
}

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

// TestNewEvaluator_RecursiveRules lists the rules of the grammar that recurse, and for each an input that recurses
// 1,000,000 deep through it, with and without parentheses (fewer times when the text would pass the length limit).
// The query is refused before the parser runs: nothing recurses, so there is no stack overflow, which the Go runtime
// cannot recover.
//
//	query (parenExp)         bounded by the nesting limit: each level is a "(" token
//	query (logicalExp)       the operands of "and" and "or" are a loop in the parser, and a deep tree needs a "(" for
//	                         each level: the nesting limit; a flat chain is bounded by the token limit
//	attrPath                 a loop in the grammar since #275, still bounded by the path limit: the longest chain of
//	                         attribute names joined by "."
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
		{name: "attrPath after not", rule: repeatToLimit("not (a.") + "a pr", wantLimit: parser.LimitNesting},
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
