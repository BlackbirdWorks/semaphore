package parser_test

import (
	"runtime"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/rules/parser"
	"github.com/blackbirdworks/semaphore/testhelpers/allocguard"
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

// limitCost is the cost of NewEvaluator for a rule: the allocations and the bytes allocated, read from the runtime,
// which counts the whole process.
func limitCost(tb testing.TB, rule string) (float64, float64) {
	tb.Helper()

	var before, after runtime.MemStats

	runtime.GC()
	runtime.ReadMemStats(&before)

	eval, err := parser.NewEvaluator(rule)

	runtime.ReadMemStats(&after)
	require.NoError(tb, err)
	runtime.KeepAlive(eval)

	return float64(after.Mallocs - before.Mallocs), float64(after.TotalAlloc - before.TotalAlloc)
}

// TestNewEvaluator_LimitsAllocationsBudget is the compile side of the allocation guard: the allocations and the heap
// of NewEvaluator for a query of 1, 5 and 20 terms, and for the worst query that each limit accepts. The cost of
// the worst query is what the limits allow an input to ask of the process, and the documentation of the query
// language quotes it. The budget of a row is the figure that was measured; the rule of the guard is in
// [TestEvaluator_Process_AllocationsBudget].
//
//nolint:paralleltest // the runtime counts the allocations of the whole process, parallel tests included
func TestNewEvaluator_LimitsAllocationsBudget(t *testing.T) {
	strList := make([]string, parser.MaxListElements)
	for i := range strList {
		strList[i] = `"user-` + strconv.Itoa(i) + `"`
	}

	tests := []struct {
		name string
		rule string
		// wantAllocs is the number of allocations, wantMiB the heap allocated, in MiB
		wantAllocs float64
		wantMiB    float64
	}{
		{name: "1 term", rule: termsRule(1), wantAllocs: 97, wantMiB: 0.01},
		{name: "5 terms", rule: termsRule(5), wantAllocs: 286, wantMiB: 0.02},
		{name: "20 terms", rule: termsRule(20), wantAllocs: 918, wantMiB: 0.06},
		{
			name:       "nesting at the limit",
			rule:       "not " + parenNest(parser.MaxNestingDepth),
			wantAllocs: 2099,
			wantMiB:    0.16,
		},
		{name: "path at the limit", rule: pathRule(parser.MaxPathDepth), wantAllocs: 570, wantMiB: 0.03},
		{
			name:       "list of equal ints at the limit",
			rule:       intListRule(parser.MaxListElements),
			wantAllocs: 4500149,
			wantMiB:    351.3,
		},
		{
			name:       "list of strings at the limit",
			rule:       "a in [" + strings.Join(strList, ",") + "]",
			wantAllocs: 4000731,
			wantMiB:    413.7,
		},
		{name: "tokens at the limit", rule: termsRule(termsAtTokenLimit), wantAllocs: 525114, wantMiB: 40.8},
		{
			name:       "one string literal at the length limit",
			rule:       `a eq "` + strings.Repeat("x", parser.MaxQueryBytes-8) + `"`,
			wantAllocs: 95,
			wantMiB:    48,
		},
		{
			name:       "whitespace at the length limit",
			rule:       aEqOne + strings.Repeat(" ", parser.MaxQueryBytes-len(aEqOne)),
			wantAllocs: 97,
			wantMiB:    8,
		},
	}

	for _, tt := range tests {
		// the first compile of a shape fills the caches of the parser, which later compiles find: measure the
		// second, except for a query of megabytes, which is far above the size of a cache
		if len(tt.rule) < 1<<20 {
			limitCost(t, tt.rule)
		}

		allocs, bytes := limitCost(t, tt.rule)
		mib := bytes / (1 << 20)

		t.Logf("%-40s %v allocations, %.2f MiB", tt.name, allocs, mib)
		allocguard.Assert(t, tt.name+" (allocations)", tt.wantAllocs, allocs)
		allocguard.Assert(t, tt.name+" (MiB)", tt.wantMiB, mib)
	}
}
