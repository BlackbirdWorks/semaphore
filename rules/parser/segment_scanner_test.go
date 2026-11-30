package parser_test

import (
	"math/rand/v2"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/antlr4-go/antlr/v4"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/rules/parser"
)

// The rewrite of the segment() calls is a text transformation in front of the generated lexer. These tests are its
// safety argument: the rules that the evaluator takes for calls of segment() are compared with the token stream
// that the real lexer reads.

// lexErrorCounter counts the errors that the lexer reports.
type lexErrorCounter struct {
	*antlr.DefaultErrorListener

	errs int
}

func (l *lexErrorCounter) SyntaxError(antlr.Recognizer, any, int, int, string, antlr.RecognitionException) {
	l.errs++
}

const segmentKeyword = "segment"

type lexedToken struct {
	text       string
	start, end int // byte offsets, end excluded
	kind       int
}

// lexAll returns the tokens of text and whether the lexer reported no error. Positions are in bytes.
func lexAll(text string) ([]lexedToken, bool) {
	byteOf := make([]int, 0, len(text)+1)
	for i := range text {
		byteOf = append(byteOf, i)
	}

	byteOf = append(byteOf, len(text))

	listener := &lexErrorCounter{DefaultErrorListener: antlr.NewDefaultErrorListener()}
	lexer := parser.NewJsonQueryLexer(antlr.NewInputStream(text))
	lexer.RemoveErrorListeners()
	lexer.AddErrorListener(listener)

	all := lexer.GetAllTokens()
	tokens := make([]lexedToken, 0, len(all))

	for _, tok := range all {
		tokens = append(tokens, lexedToken{
			text: tok.GetText(), kind: tok.GetTokenType(),
			start: byteOf[tok.GetStart()], end: byteOf[tok.GetStop()+1],
		})
	}

	return tokens, listener.errs == 0
}

func isBlank(kind int) bool {
	return kind == parser.JsonQueryLexerSP || kind == parser.JsonQueryLexerNEWLINE
}

// callSpans returns the span (byte offsets) of every call of segment() that the lexer sees: an ATTRNAME token
// segment followed by an opening parenthesis, up to the closing one. afterIn is true for the calls that follow the
// IN keyword.
func callSpans(tokens []lexedToken, ruleLen int) ([][2]int, []bool) {
	var (
		spans   [][2]int
		afterIn []bool
	)

	for i, tok := range tokens {
		if tok.kind != parser.JsonQueryLexerATTRNAME || tok.text != segmentKeyword {
			continue
		}

		next := i + 1
		for next < len(tokens) && isBlank(tokens[next].kind) {
			next++
		}

		prev := i - 1
		for prev >= 0 && isBlank(tokens[prev].kind) {
			prev--
		}

		if next >= len(tokens) || tokens[next].kind != parser.JsonQueryLexerT__0 {
			continue
		}

		end := ruleLen

		for _, later := range tokens[next:] {
			if later.kind == parser.JsonQueryLexerT__1 { // ")"
				end = later.end

				break
			}
		}

		spans = append(spans, [2]int{tok.start, end})
		afterIn = append(afterIn, prev >= 0 && tokens[prev].kind == parser.JsonQueryLexerIN)
	}

	return spans, afterIn
}

// checkScannerAgreesWithLexer reports every disagreement between the evaluator and the lexer on rule.
func checkScannerAgreesWithLexer(t *testing.T, rule string) {
	t.Helper()

	if !utf8.ValidString(rule) {
		return
	}

	tokens, clean := lexAll(rule)
	if !clean {
		return
	}

	has := parser.HasSegmentCall(rule)
	spans, afterIn := callSpans(tokens, len(rule))

	for _, isAfterIn := range afterIn {
		if isAfterIn {
			require.True(t, has, "a call after in is not missed: %q", rule)
		}
	}

	// a rule that the evaluator takes for a rule with segment terms has a call that the lexer sees
	eval, err := parser.NewEvaluator(rule)
	if err != nil || !eval.HasSegments() {
		return
	}

	require.True(t, has, "HasSegmentCall and NewEvaluator agree: %q", rule)
	require.NotEmpty(t, spans, "a term that the lexer does not see as a call: %q", rule)
	require.LessOrEqual(t, len(eval.SegmentTerms()), len(spans), "a term for each call at most: %q", rule)
}

func scannerAlphabet() []string {
	return []string{
		"segment",
		"SEGMENT",
		"Segment",
		"in",
		"IN",
		"In",
		"(",
		")",
		`"`,
		`\`,
		`\"`,
		`\\`,
		"a",
		"k",
		"x1",
		" ",
		"  ",
		"\n",
		"\r",
		"\t",
		"é",
		"\u65e5",
		"\x01",
		"\x02",
		"eq",
		"ne",
		"1",
		"and",
		"or",
		"not",
		"[",
		"]",
		",",
		".",
		"-",
		"_",
		`"beta"`,
		`segment("a")`,
		`in segment("a")`,
		`k in segment("beta")`,
		`"segment("`,
		`a.segment`,
		"mysegment",
	}
}

func TestHasSegmentCallAgreesWithLexerOnGeneratedRules(t *testing.T) {
	t.Parallel()

	alphabet := scannerAlphabet()
	rng := rand.New(rand.NewPCG(14, 20))

	for range 30000 {
		var rule strings.Builder

		for range 1 + rng.IntN(14) {
			rule.WriteString(alphabet[rng.IntN(len(alphabet))])
		}

		checkScannerAgreesWithLexer(t, rule.String())
	}
}

func FuzzHasSegmentCallAgreesWithLexer(f *testing.F) {
	for _, seed := range []string{
		`k in segment("a")`, `segment eq "x" and k in segment("b")`, `x eq "segment(" and k IN segment("a")`,
		"k in segment (\r\n\"a\"\t)", `"a\"segment(\"" in segment("b")`, "é in segment(\"a\")", "k in segment(\"a\x01\")",
		`k in segmentx("a")`, `k in a.segment("a")`, `k in segment("a"`,
	} {
		f.Add(seed)
	}

	f.Fuzz(func(t *testing.T, rule string) {
		checkScannerAgreesWithLexer(t, rule)
	})
}

func TestNewEvaluatorSegmentCalls(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		rule      string
		wantTerms []parser.SegmentTerm
	}{
		{
			name:      "a call inside a string is left alone",
			rule:      `name eq "segment(\"a\")" and k in segment("a")`,
			wantTerms: []parser.SegmentTerm{{Name: "a", Path: []string{"k"}}},
		},
		{
			name:      "an in over a plain string is not a segment term",
			rule:      `name in "abc" and k in segment("a")`,
			wantTerms: []parser.SegmentTerm{{Name: "a", Path: []string{"k"}}},
		},
		{
			name:      "an in over an empty string is not a segment term",
			rule:      `name in "" or k in segment("a")`,
			wantTerms: []parser.SegmentTerm{{Name: "a", Path: []string{"k"}}},
		},
		{
			name:      "the name of the segment is the string of the call",
			rule:      `k in segment("beta")`,
			wantTerms: []parser.SegmentTerm{{Name: "beta", Path: []string{"k"}}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			eval, err := parser.NewEvaluator(tt.rule)
			require.NoError(t, err)
			assert.True(t, eval.HasSegments())
			assert.Equal(t, tt.wantTerms, eval.SegmentTerms())
		})
	}
}
