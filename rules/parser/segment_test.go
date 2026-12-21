package parser_test

import (
	"math/rand/v2"
	"strconv"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/antlr4-go/antlr/v4"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/rules/parser"
)

const (
	attrKey          = "key"
	attrTargetingKey = "targetingKey"
	attrEmail        = "email"
	attrAge          = "age"
	attrSegment      = "segment"
	attrPlan         = "plan"
	attrUser         = "user"
	planPro          = "pro"
	errBadName       = "invalid segment name"
	errNotLiteral    = "must be a string literal"
	errNotAfterIn    = `only valid as the right side of "in"`
	ruleSegmentX     = `segment eq "x"`
	ruleSegmentS     = `targetingKey in segment("s")`
	ruleSegmentNotS  = `not (targetingKey in segment("s"))`
	ruleSegmentAorB  = `targetingKey in segment("a") or email in segment("b")`
)

const segmentKeyword = "segment"

// The rewrite of the segment() calls is a text transformation in front of the generated lexer. These tests are its
// safety argument: the rules that the evaluator takes for calls of segment() are compared with the token stream
// that the real lexer reads.

// lexErrorCounter counts the errors that the lexer reports.
type lexErrorCounter struct {
	*antlr.DefaultErrorListener

	errs int
}

type lexedToken struct {
	text       string
	start, end int // byte offsets, end excluded
	kind       int
}

func TestSegmentRuleParsing(t *testing.T) {
	t.Parallel()

	long := strings.Repeat("a", parser.MaxSegmentNameLen)

	tests := []struct {
		name      string
		rule      string
		wantErr   string // substring of the error, empty for a valid rule
		wantTerms []parser.SegmentTerm
	}{
		{
			name:      "simple",
			rule:      `targetingKey in segment("beta-users")`,
			wantTerms: []parser.SegmentTerm{{Name: "beta-users", Path: []string{attrTargetingKey}}},
		},
		{
			name:      "upper case IN",
			rule:      `targetingKey IN segment("a")`,
			wantTerms: []parser.SegmentTerm{{Name: "a", Path: []string{attrTargetingKey}}},
		},
		{
			name:      "nested attribute",
			rule:      `user.email in segment("a")`,
			wantTerms: []parser.SegmentTerm{{Name: "a", Path: []string{"user", attrEmail}}},
		},
		{
			name:      "blanks inside the call",
			rule:      "key in segment (  \"a\"\t)",
			wantTerms: []parser.SegmentTerm{{Name: "a", Path: []string{attrKey}}},
		},
		{
			name:      "blank lines around",
			rule:      "\n  key in segment(\"a\")  \n",
			wantTerms: []parser.SegmentTerm{{Name: "a", Path: []string{attrKey}}},
		},
		{
			name: "and or not parenthesis",
			rule: `targetingKey in segment("a") and not (email in segment("b")) or (x eq 1 and key in segment("c"))`,
			wantTerms: []parser.SegmentTerm{
				{Name: "a", Path: []string{attrTargetingKey}},
				{Name: "b", Path: []string{attrEmail}},
				{Name: "c", Path: []string{attrKey}},
			},
		},
		{
			name:      "the same term twice is one term",
			rule:      `key in segment("a") or key in segment("a")`,
			wantTerms: []parser.SegmentTerm{{Name: "a", Path: []string{attrKey}}},
		},
		{
			name: "same segment for two attributes is two terms",
			rule: `key in segment("a") or email in segment("a")`,
			wantTerms: []parser.SegmentTerm{
				{Name: "a", Path: []string{attrKey}},
				{Name: "a", Path: []string{attrEmail}},
			},
		},
		{
			name:      "longest name",
			rule:      `key in segment("` + long + `")`,
			wantTerms: []parser.SegmentTerm{{Name: long, Path: []string{attrKey}}},
		},
		{
			name:      "name charset",
			rule:      `key in segment("a_b-c9")`,
			wantTerms: []parser.SegmentTerm{{Name: "a_b-c9", Path: []string{attrKey}}},
		},
		{
			name:      "unicode in another string of the rule",
			rule:      `name eq "é" and key in segment("a")`,
			wantTerms: []parser.SegmentTerm{{Name: "a", Path: []string{attrKey}}},
		},
		{name: "name too long", rule: `key in segment("` + long + `a")`, wantErr: errBadName},
		{name: "empty name", rule: `key in segment("")`, wantErr: errBadName},
		{name: "upper case name", rule: `key in segment("Beta")`, wantErr: errBadName},
		{name: "unicode name", rule: `key in segment("bétà")`, wantErr: errBadName},
		{name: "space in name", rule: `key in segment("a b")`, wantErr: errBadName},
		{name: "escape in name", rule: `key in segment("a\"b")`, wantErr: errBadName},
		{name: "name is not a literal", rule: `key in segment(beta)`, wantErr: errNotLiteral},
		{name: "number name", rule: `key in segment(1)`, wantErr: errNotLiteral},
		{name: "no argument", rule: `key in segment()`, wantErr: errNotLiteral},
		{name: "two arguments", rule: `key in segment("a", "b")`, wantErr: "exactly one argument"},
		{name: "unclosed call", rule: `key in segment("a"`, wantErr: "exactly one argument"},
		{name: "unterminated name", rule: `key in segment("a`, wantErr: "unterminated segment name"},
		{name: "not after in", rule: `key eq segment("a")`, wantErr: errNotAfterIn},
		{name: "call alone", rule: `segment("a")`, wantErr: errNotAfterIn},
		{name: "left side", rule: `segment("a") in key`, wantErr: errNotAfterIn},
		{name: "in list", rule: `key in [segment("a")]`, wantErr: errNotAfterIn},
		{name: "marker byte", rule: "key in segment(\"a\") and x eq \"\x01\"", wantErr: "control characters"},
		{name: "pad byte", rule: "key in segment(\"a\") and x eq \"\x02\"", wantErr: "control characters"},
		{name: "no argument end", rule: `key in segment(`, wantErr: errNotLiteral},
		{name: "syntax error elsewhere", rule: `key in segment("a") and`, wantErr: "invalid rule"},

		// the word segment as an attribute or inside a string is not the function
		{name: "attribute named segment", rule: ruleSegmentX},
		{name: "attribute segment in list", rule: `segment in ["a", "b"]`},
		{name: "nested attribute segment", rule: `a.segment eq "x"`},
		{name: "attribute ending in segment", rule: `mysegment eq "x"`},
		{
			name: "attribute segment then call",
			rule: `segment eq "x" and key in segment("a")`,
			wantTerms: []parser.SegmentTerm{
				{Name: "a", Path: []string{attrKey}},
			},
		},
		{name: "function text in a string", rule: `name eq "key in segment(\"a\")"`},
		{name: "function text in a string, unbalanced", rule: `name eq "segment(("`},
		{name: "a plain rule", rule: `age gt 18`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			evaluator, err := parser.NewEvaluator(tt.rule)
			if tt.wantErr != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tt.wantErr)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.wantTerms, evaluator.SegmentTerms())
			assert.Equal(t, len(tt.wantTerms) > 0, evaluator.HasSegments())
		})
	}
}

func TestSegmentErrorsCarryTheOffsetAndTheSentinel(t *testing.T) {
	t.Parallel()

	rule := `age gt 18 and key in segment("Bad")`

	_, err := parser.NewEvaluator(rule)
	require.ErrorIs(t, err, parser.ErrSegmentSyntax)

	var segErr *parser.SegmentError

	require.ErrorAs(t, err, &segErr)
	assert.Equal(t, strings.Index(rule, `Bad`), segErr.Offset)
}

func TestSegmentRuleTooManyTerms(t *testing.T) {
	t.Parallel()

	terms := make([]string, 0, parser.MaxSegmentTerms+1)
	for i := range parser.MaxSegmentTerms + 1 {
		terms = append(terms, `key in segment("s`+strings.Repeat("a", i)+`")`)
	}

	_, err := parser.NewEvaluator(strings.Join(terms, " or "))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "too many")

	_, err = parser.NewEvaluator(strings.Join(terms[:parser.MaxSegmentTerms], " or "))
	require.NoError(t, err)
}

func TestSegmentSyntaxErrorOfTheRestOfTheRule(t *testing.T) {
	t.Parallel()

	// the call is replaced by a literal of the same length, so the column of a later error does not move
	_, err := parser.NewEvaluator(`key in segment("beta") and age gt`)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "line 1:33", "the end of the rule is at the column it has in the rule as written")
}

func TestProcessSegmentsThreeValued(t *testing.T) {
	t.Parallel()

	const (
		member    = parser.SegmentMember
		notMember = parser.SegmentNotMember
		unknown   = parser.SegmentUnknown
	)

	items := map[string]any{attrTargetingKey: "k", attrEmail: "e@x", attrAge: 30, attrPlan: planPro}

	tests := []struct {
		name   string
		rule   string
		states []parser.SegmentState
		want   parser.Match
	}{
		{name: "member", rule: ruleSegmentS, states: []parser.SegmentState{member}, want: parser.MatchYes},
		{
			name:   "not member",
			rule:   `targetingKey in segment("s")`,
			states: []parser.SegmentState{notMember},
			want:   parser.MatchNo,
		},
		{
			name:   "unknown",
			rule:   `targetingKey in segment("s")`,
			states: []parser.SegmentState{unknown},
			want:   parser.MatchUnknown,
		},
		{
			name:   "exclude: not member",
			rule:   ruleSegmentNotS,
			states: []parser.SegmentState{notMember},
			want:   parser.MatchYes,
		},
		{
			name:   "exclude: member",
			rule:   ruleSegmentNotS,
			states: []parser.SegmentState{member},
			want:   parser.MatchNo,
		},
		{
			name:   "exclude: unknown",
			rule:   ruleSegmentNotS,
			states: []parser.SegmentState{unknown},
			want:   parser.MatchUnknown,
		},
		{
			name: "include and exclude", rule: `targetingKey in segment("in") and not (email in segment("out"))`,
			states: []parser.SegmentState{member, notMember}, want: parser.MatchYes,
		},
		{
			name:   "include and exclude, excluded",
			rule:   `targetingKey in segment("in") and not (email in segment("out"))`,
			states: []parser.SegmentState{member, member},
			want:   parser.MatchNo,
		},
		{
			name: "mixed with an attribute, true", rule: `plan eq "pro" and targetingKey in segment("s")`,
			states: []parser.SegmentState{member}, want: parser.MatchYes,
		},
		{
			name:   "mixed with an attribute, false is independent of unknown",
			rule:   `plan eq "free" and targetingKey in segment("s")`,
			states: []parser.SegmentState{unknown},
			want:   parser.MatchNo,
		},
		{
			name:   "mixed with an attribute, true depends on unknown",
			rule:   `plan eq "pro" and targetingKey in segment("s")`,
			states: []parser.SegmentState{unknown},
			want:   parser.MatchUnknown,
		},
		{
			name: "or, independent: true or unknown", rule: `plan eq "pro" or targetingKey in segment("s")`,
			states: []parser.SegmentState{unknown}, want: parser.MatchYes,
		},
		{
			name: "or, dependent: false or unknown", rule: `plan eq "free" or targetingKey in segment("s")`,
			states: []parser.SegmentState{unknown}, want: parser.MatchUnknown,
		},
		{
			name: "or of two segments, one member", rule: ruleSegmentAorB,
			states: []parser.SegmentState{unknown, member}, want: parser.MatchYes,
		},
		{
			name: "or of two segments, none member", rule: ruleSegmentAorB,
			states: []parser.SegmentState{notMember, notMember}, want: parser.MatchNo,
		},
		{
			name: "or of two segments, one unknown", rule: ruleSegmentAorB,
			states: []parser.SegmentState{notMember, unknown}, want: parser.MatchUnknown,
		},
		{
			name: "and of two segments, one not member", rule: `targetingKey in segment("a") and email in segment("b")`,
			states: []parser.SegmentState{unknown, notMember}, want: parser.MatchNo,
		},
		{
			name: "not of an or with unknown but decided", rule: `not (plan eq "pro" or targetingKey in segment("s"))`,
			states: []parser.SegmentState{unknown}, want: parser.MatchNo,
		},
		{
			name:   "same term used twice reads the same state",
			rule:   `targetingKey in segment("s") or not (targetingKey in segment("s"))`,
			states: []parser.SegmentState{unknown},
			want:   parser.MatchUnknown,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			evaluator, err := parser.NewEvaluator(tt.rule)
			require.NoError(t, err)

			got, err := evaluator.ProcessSegments(items, tt.states)
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestProcessSegmentsErrors(t *testing.T) {
	t.Parallel()

	evaluator, err := parser.NewEvaluator(`targetingKey in segment("s") and age gt 3`)
	require.NoError(t, err)

	t.Run("wrong number of states", func(t *testing.T) {
		t.Parallel()

		_, procErr := evaluator.ProcessSegments(map[string]any{attrAge: 5}, nil)
		require.ErrorIs(t, procErr, parser.ErrSegmentStates)
	})

	t.Run("Process refuses a rule with segment terms", func(t *testing.T) {
		t.Parallel()

		ok, procErr := evaluator.Process(map[string]any{attrAge: 5})
		require.ErrorIs(t, procErr, parser.ErrSegmentsNotResolved)
		assert.False(t, ok)
	})
}

func TestProcessSegmentsReportsTheErrorOfAnotherTerm(t *testing.T) {
	t.Parallel()

	evaluator, err := parser.NewEvaluator(`plan gt true and targetingKey in segment("s")`)
	require.NoError(t, err)

	got, err := evaluator.ProcessSegments(
		map[string]any{attrPlan: planPro},
		[]parser.SegmentState{parser.SegmentMember},
	)
	require.Error(t, err)
	assert.Equal(t, parser.MatchUnknown, got)
}

func TestRulesWithoutSegmentsAreUnchanged(t *testing.T) {
	t.Parallel()

	tests := []struct {
		items map[string]any
		name  string
		rule  string
		want  bool
	}{
		{name: "attribute named segment", rule: ruleSegmentX, items: map[string]any{attrSegment: "x"}, want: true},
		{
			name:  "attribute named segment, other value",
			rule:  `segment eq "x"`,
			items: map[string]any{attrSegment: "y"},
			want:  false,
		},
		{name: "list on segment", rule: `segment in ["a","b"]`, items: map[string]any{attrSegment: "b"}, want: true},
		{
			name:  "marker-like text in a string",
			rule:  `name eq "segment(a)"`,
			items: map[string]any{"name": `segment(a)`},
			want:  true,
		},
		{
			name:  "control character without a call",
			rule:  "name eq \"\x01a\"",
			items: map[string]any{"name": "\x01a"},
			want:  true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			evaluator, err := parser.NewEvaluator(tt.rule)
			require.NoError(t, err)
			assert.False(t, evaluator.HasSegments())

			got, err := evaluator.Process(tt.items)
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestValidSegmentName(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		in   string
		want bool
	}{
		{name: "letters", in: "abc", want: true},
		{name: "all the classes", in: "a-b_c0", want: true},
		{name: "one char", in: "a", want: true},
		{name: "64 chars", in: strings.Repeat("a", 64), want: true},
		{name: "65 chars", in: strings.Repeat("a", 65), want: false},
		{name: "empty", in: "", want: false},
		{name: "upper", in: "A", want: false},
		{name: "dot", in: "a.b", want: false},
		{name: "slash", in: "a/b", want: false},
		{name: "unicode", in: "é", want: false},
		{name: "nul", in: "a\x00", want: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, parser.ValidSegmentName(tt.in))
		})
	}
}

func TestSegmentEnumsPrint(t *testing.T) {
	t.Parallel()

	assert.Equal(t, "member", parser.SegmentMember.String())
	assert.Equal(t, "notMember", parser.SegmentNotMember.String())
	assert.Equal(t, "unknown", parser.SegmentUnknown.String())
	assert.Equal(t, "SegmentState(9)", parser.SegmentState(9).String())
	assert.Equal(t, "yes", parser.MatchYes.String())
	assert.Equal(t, "no", parser.MatchNo.String())
	assert.Equal(t, "unknown", parser.MatchUnknown.String())
	assert.Equal(t, "Match(9)", parser.Match(9).String())
}

func FuzzSegmentRule(f *testing.F) {
	for _, seed := range []string{
		`targetingKey in segment("a")`,
		`not (a in segment("b")) and c eq 1`,
		`segment eq "x"`,
		`key in segment ( "a" ) or key in segment("a")`,
		"key in segment(\"a\"\x01)",
		`key in segment("`,
		`segment(segment("a"))`,
		`x in segment("é")`,
	} {
		f.Add(seed)
	}

	f.Fuzz(func(t *testing.T, rule string) {
		evaluator, err := parser.NewEvaluator(rule)
		require.NotErrorIs(t, err, parser.ErrNotCompiled, "a rule that parses must compile")

		if err != nil || !evaluator.HasSegments() {
			return
		}

		terms := evaluator.SegmentTerms()
		require.NotEmpty(t, terms)
		require.LessOrEqual(t, len(terms), parser.MaxSegmentTerms)

		for _, term := range terms {
			require.True(t, parser.ValidSegmentName(term.Name), "term %+v", term)
			require.NotEmpty(t, term.Path, "term %+v", term)
		}

		// compile -> evaluate with every state is stable and never panics
		for _, state := range []parser.SegmentState{parser.SegmentUnknown, parser.SegmentNotMember, parser.SegmentMember} {
			states := make([]parser.SegmentState, len(terms))
			for i := range states {
				states[i] = state
			}

			//nolint:errcheck // test inspects evaluation result or debug trace directly
			first, _ := evaluator.ProcessSegments(map[string]any{}, states)
			//nolint:errcheck // test inspects evaluation result or debug trace directly
			second, _ := evaluator.ProcessSegments(map[string]any{}, states)

			require.Equal(t, first, second, "evaluation is not stable")
		}
	})
}

func TestMatchHelpers(t *testing.T) {
	t.Parallel()

	assert.Equal(t, parser.MatchNo, parser.MatchYes.Not())
	assert.Equal(t, parser.MatchYes, parser.MatchNo.Not())
	assert.Equal(t, parser.MatchUnknown, parser.MatchUnknown.Not())
	assert.Equal(t, parser.MatchUnknown, parser.Match(9).Not())

	assert.Equal(t, parser.MatchYes, parser.SegmentMember.Match())
	assert.Equal(t, parser.MatchNo, parser.SegmentNotMember.Match())
	assert.Equal(t, parser.MatchUnknown, parser.SegmentUnknown.Match())
	assert.Equal(t, parser.MatchUnknown, parser.SegmentState(9).Match())
}

// The rows were recorded on the engine before the segments existed: a rule that does not call segment() parses and
// evaluates as it did, multi-line rules included (a line end without a blank before it is a syntax error there).
func TestRulesWithoutSegmentsParseAsBefore(t *testing.T) {
	t.Parallel()

	items := map[string]any{"a": 1, "b": 2, "segment": "x"}

	tests := []struct {
		name      string
		rule      string
		wantErr   bool
		wantMatch bool
	}{
		{name: "crlf before and", rule: "a eq 1\r\nand b eq 2", wantErr: true},
		{name: "lf before and", rule: "a eq 1\nand b eq 2", wantErr: true},
		{name: "crlf lines", rule: "a eq 1\r\n  and\r\n  b eq 2\r\n", wantErr: true},
		{name: "crlf in parenthesis", rule: "(a eq 1\r\n and b eq 2)", wantErr: true},
		{name: "crlf in a string", rule: "a eq \"x\r\ny\""},
		{name: "tab between terms", rule: "a eq 1 and\tb eq 2", wantMatch: true},
		{name: "crlf with an attribute named segment", rule: "segment eq \"x\"\r\nand b eq 1", wantErr: true},
		{name: "crlf in a list", rule: "a in [\"x\",\r\n\"y\"]", wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			evaluator, err := parser.NewEvaluator(tt.rule)
			if tt.wantErr {
				require.Error(t, err)

				return
			}

			require.NoError(t, err)
			assert.False(t, evaluator.HasSegments())

			got, err := evaluator.Process(items)
			require.NoError(t, err)
			assert.Equal(t, tt.wantMatch, got)
		})
	}
}

func TestSegmentErrorOffsetsAreBytes(t *testing.T) {
	t.Parallel()

	// "é" is 2 bytes and 1 rune, "\u65e5" 3 bytes and 1 rune: the offset counts bytes of the rule as written
	rule := "name eq \"é\u65e5\" and key in segment(\"Bad\")"

	_, err := parser.NewEvaluator(rule)
	require.ErrorIs(t, err, parser.ErrSegmentSyntax)

	var segErr *parser.SegmentError

	require.ErrorAs(t, err, &segErr)
	assert.Equal(t, strings.Index(rule, "Bad"), segErr.Offset)
	assert.NotEqual(t, len([]rune(rule[:segErr.Offset])), segErr.Offset, "the offset is not a count of runes")
	assert.Contains(t, err.Error(), "offset "+strconv.Itoa(segErr.Offset))
}

func TestHasSegmentCall(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		rule string
		want bool
	}{
		{name: "a call", rule: `k in segment("a")`, want: true},
		{name: "an invalid call", rule: `k in segment(a)`, want: true},
		{name: "an attribute", rule: `segment eq "a"`},
		{name: "in a string", rule: `k eq "in segment(\"a\")"`},
		{name: "no word", rule: `age gt 1`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, parser.HasSegmentCall(tt.rule))
		})
	}
}

func TestProcessUntilSegment(t *testing.T) {
	t.Parallel()

	// "user" is a string: reading user.id fails
	items := map[string]any{attrPlan: planPro, attrUser: "x"}

	tests := []struct {
		name        string
		rule        string
		wantReached bool
		wantMatch   bool
		wantErr     bool
	}{
		{name: "false and a segment: decided", rule: `plan eq "free" and a in segment("x")`},
		{name: "true or a segment: decided", rule: `plan eq "pro" or a in segment("x")`, wantMatch: true},
		{name: "true and a segment: reached", rule: `plan eq "pro" and a in segment("x")`, wantReached: true},
		{name: "a segment or true: reached first", rule: `a in segment("x") or plan eq "pro"`, wantReached: true},
		{name: "a segment alone: reached", rule: `a in segment("x")`, wantReached: true},
		{name: "not of a decided or", rule: `not (plan eq "pro" or a in segment("x"))`},
		{
			name:      "nested: the decided side stops it",
			rule:      `(plan eq "pro" or a in segment("x")) or b in segment("y")`,
			wantMatch: true,
		},
		{
			name:        "nested: the first segment is reached",
			rule:        `(a in segment("x") or plan eq "pro") or b in segment("y")`,
			wantReached: true,
		},
		{
			name:    "an operand that fails before any segment is the error",
			rule:    `user.id eq "x" or a in segment("x")`,
			wantErr: true,
		},
		{
			name:        "an operand after the segment is not read",
			rule:        `a in segment("x") or user.id eq "x"`,
			wantReached: true,
		},
		{
			name:      "an operand after a decision is not read",
			rule:      `plan eq "pro" or user.id eq "x" or a in segment("x")`,
			wantMatch: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			evaluator, err := parser.NewEvaluator(tt.rule)
			require.NoError(t, err)

			match, reached, err := evaluator.ProcessUntilSegment(items)
			if tt.wantErr {
				require.Error(t, err)
				assert.False(t, reached)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.wantReached, reached)

			if !tt.wantReached {
				assert.Equal(t, tt.wantMatch, match)
			}
		})
	}
}

// The second pass evaluates the whole rule left to right: an unknown term does not stop it, an operand that is
// reached and fails makes the rule fail, an operand that a decided result makes unnecessary is not read.
func TestProcessSegmentsEvaluatesWhatItReaches(t *testing.T) {
	t.Parallel()

	const (
		member    = parser.SegmentMember
		notMember = parser.SegmentNotMember
		unknown   = parser.SegmentUnknown
		orRule    = `a in segment("s") or user.id eq "staff"`
		andRule   = `a in segment("s") and user.id eq "staff"`
	)

	// "user" is a string: reading user.id fails
	items := map[string]any{attrUser: "x"}

	tests := []struct {
		name      string
		rule      string
		state     parser.SegmentState
		wantMatch parser.Match
		wantErr   bool
	}{
		{name: "or: a member never reads the operand", rule: orRule, state: member, wantMatch: parser.MatchYes},
		{name: "or: a non member reads it and fails", rule: orRule, state: notMember, wantErr: true},
		{name: "or: an unknown term reads it and fails", rule: orRule, state: unknown, wantErr: true},
		{name: "and: a non member never reads the operand", rule: andRule, state: notMember, wantMatch: parser.MatchNo},
		{name: "and: a member reads it and fails", rule: andRule, state: member, wantErr: true},
		{name: "and: an unknown term reads it and fails", rule: andRule, state: unknown, wantErr: true},
		{
			name: "unknown or true is true", rule: `a in segment("s") or user eq "x"`, state: unknown,
			wantMatch: parser.MatchYes,
		},
		{
			name: "unknown or false is unknown", rule: `a in segment("s") or user eq "y"`, state: unknown,
			wantMatch: parser.MatchUnknown,
		},
		{
			name: "unknown and false is false", rule: `a in segment("s") and user eq "y"`, state: unknown,
			wantMatch: parser.MatchNo,
		},
		{
			name: "unknown and true is unknown", rule: `a in segment("s") and user eq "x"`, state: unknown,
			wantMatch: parser.MatchUnknown,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			evaluator, err := parser.NewEvaluator(tt.rule)
			require.NoError(t, err)

			match, err := evaluator.ProcessSegments(items, []parser.SegmentState{tt.state})
			if tt.wantErr {
				require.Error(t, err)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.wantMatch, match)
		})
	}
}

func (l *lexErrorCounter) SyntaxError(antlr.Recognizer, any, int, int, string, antlr.RecognitionException) {
	l.errs++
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
			_, _ = rule.WriteString(alphabet[rng.IntN(len(alphabet))])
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
