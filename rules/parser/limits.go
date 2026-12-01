package parser

import (
	"errors"
	"fmt"

	"github.com/antlr4-go/antlr/v4"
)

// The limits of a query. A query is input: it comes from a flag file in a bucket, and the cost of compiling it must be
// bounded before the parser runs. A stack overflow is a fatal error of the Go runtime and cannot be recovered, so the
// nesting limit is the only defence against it.
//
// The limits are computed from the tokens of the generated lexer, as it reads them, and the parser reads the same
// tokens: there is no second tokenizer that can disagree with the lexer. The first token over a limit stops the
// lexer, so a refused query costs a few tokens and not the whole text. The length is the only limit read from the
// text.
//
// The limits are far above what real queries need (the longest query of the repository's fixtures, docs and tests is
// a few hundred bytes with 3 levels of nesting, paths of 3 segments and lists of 100 elements; the biggest known
// real list holds 300,000 ids) and far below the point where the cost turns into an outage. The documentation of the
// query language lists them with the measured cost of the worst query at each limit.
const (
	// MaxQueryBytes is the longest query, in bytes. 8 MiB holds a list of 300,000 ids (4.5 MB) with a wide margin.
	MaxQueryBytes = 8 << 20
	// MaxNestingDepth is the deepest nesting of parentheses and brackets, as the open and close tokens nest. The
	// generated parser recurses once for each level and the Go stack holds about 2,000,000 levels (1 GiB): 200
	// levels use about 0.5 MB.
	MaxNestingDepth = 200
	// MaxPathDepth is the most segments of an attribute path (a.b.c has 3): the longest chain of attribute names
	// that the dots of the grammar join. The cost of a path grows with the square of its length in the generated
	// parser.
	MaxPathDepth = 32
	// MaxListElements is the most elements in all the lists of one query. The parser recurses once for each element
	// of a list and the compiler keeps the elements: 500,000 elements use about 70 MB of stack and 350 MB of heap.
	MaxListElements = 500_000
	// MaxTokens is the most tokens outside lists: attribute names, operators, numbers, string literals, parentheses,
	// dots and the blanks between them (a blank is a token of the grammar). A comparison with its blanks and the
	// "and" that joins it is 8 tokens, so this is about 12,000 terms. Every token costs about 300 bytes of heap
	// while the query is compiled.
	MaxTokens = 100_000
)

// Limit names a limit of a query.
type Limit string

// The limits that a [LimitError] names.
const (
	LimitBytes    Limit = "length in bytes"
	LimitNesting  Limit = "nesting depth"
	LimitPath     Limit = "attribute path depth"
	LimitElements Limit = "number of list elements"
	LimitTokens   Limit = "number of tokens"
)

// ErrQueryLimit is wrapped by the error of a query that exceeds a limit: it is refused before it is parsed, so it is
// not a syntax error. Use [errors.Is], or [errors.As] with [LimitError] for the limit.
var ErrQueryLimit = errors.New("query exceeds a limit")

// LimitError is the error of a query that exceeds a limit. It names the limit and the measured value, and never
// quotes the query, which may be megabytes long.
type LimitError struct {
	// Limit is the limit that the query exceeds.
	Limit Limit
	// Value is the measured value of the query when it was refused: the first value over the limit, for a limit
	// that the lexer checks token by token, and the length for the length.
	Value int
	// Max is the limit.
	Max int
}

// Error implements error.
func (e *LimitError) Error() string {
	return fmt.Sprintf("%s: the %s is %d, the limit is %d", ErrQueryLimit.Error(), e.Limit, e.Value, e.Max)
}

// Unwrap returns ErrQueryLimit.
func (*LimitError) Unwrap() error { return ErrQueryLimit }

// checkLength refuses a query that is longer than the limit. It is the first check, before the text is read.
func checkLength(rule string) error {
	if len(rule) > MaxQueryBytes {
		return &LimitError{Limit: LimitBytes, Value: len(rule), Max: MaxQueryBytes}
	}

	return nil
}

const (
	// The generated lexer names the tokens that the grammar writes as literals T__0, T__1 and so on (JsonQuery.tokens
	// lists them).
	tokOpenParen    = JsonQueryLexerT__0 // '('
	tokCloseParen   = JsonQueryLexerT__1 // ')'
	tokDot          = JsonQueryLexerT__3 // '.'
	tokOpenBracket  = JsonQueryLexerT__5 // '['
	tokCloseBracket = JsonQueryLexerT__6 // ']'
)

// stopSignal is the panic value that stops the lexer or the parser at the first syntax error: err is the error of the
// query. parseRuleText recovers it. A panic of any other kind is not caught there.
type stopSignal struct{ err error }

// limitScan holds the counters of the limits that the tokens of a query are checked against, one token at a time.
type limitScan struct {
	parens, brackets int // open parentheses and brackets
	pathNames        int // attribute names in the path that ends at the last token
	afterDot         bool
	afterName        bool
	elements         int // element tokens (ints, doubles, strings) inside brackets, over all the lists
	commas           int // commas inside brackets, over all the lists
	listOther        int // other tokens inside brackets: whatever a well-formed list does not hold
	tokens           int // tokens outside brackets
}

// readTokens reads the tokens of the lexer into a token stream, and stops at the first token over a limit. The tokens
// stay in the stream and the parser reads them from it, so the text is lexed once. A lexer error ends the work with a
// [stopSignal], from the listener of the lexer.
func readTokens(lex *JsonQueryLexer) (*antlr.CommonTokenStream, error) {
	tokens := antlr.NewCommonTokenStream(lex, antlr.TokenDefaultChannel)

	var scan limitScan

	for tok := tokens.LT(1); tok.GetTokenType() != antlr.TokenEOF; tok = tokens.LT(1) {
		err := scan.count(tok.GetTokenType())
		if err != nil {
			return nil, err
		}

		tokens.Consume()
	}

	tokens.Seek(0)

	return tokens, nil
}

// count adds a token of the given type to the counters and returns the error of the limit that it exceeds, if any.
func (l *limitScan) count(kind int) error {
	if kind == antlr.TokenEOF {
		return nil
	}

	l.trackPath(kind)

	switch kind {
	case tokOpenParen:
		l.parens++
	case tokCloseParen:
		l.parens = max(l.parens-1, 0)
	case tokOpenBracket:
		l.brackets++
	case tokCloseBracket:
		l.brackets = max(l.brackets-1, 0)
	}

	if depth := l.parens + l.brackets; depth > MaxNestingDepth {
		return &LimitError{Limit: LimitNesting, Value: depth, Max: MaxNestingDepth}
	}

	if l.pathNames > MaxPathDepth {
		return &LimitError{Limit: LimitPath, Value: l.pathNames, Max: MaxPathDepth}
	}

	if l.brackets > 0 && kind != tokOpenBracket {
		return l.countListToken(kind)
	}

	l.tokens++

	if l.tokens > MaxTokens {
		return &LimitError{Limit: LimitTokens, Value: l.tokens, Max: MaxTokens}
	}

	return nil
}

// countListToken counts a token inside brackets. The elements are counted exactly, from the element tokens, over all
// the lists of the query: the commas separate them and are not elements. The limit also holds for the commas (a list
// of n elements has n-1) and for any other token inside brackets (a well-formed list has none), each counted on its
// own, so a list of commas, of blanks or of junk is bounded at the same number of tokens. The value of the error is the
// first count over the limit.
func (l *limitScan) countListToken(kind int) error {
	var count *int

	switch kind {
	case JsonQueryLexerINT, JsonQueryLexerDOUBLE, JsonQueryLexerSTRING:
		count = &l.elements
	case JsonQueryLexerCOMMA:
		count = &l.commas
	default:
		count = &l.listOther
	}

	*count++

	if *count > MaxListElements {
		return &LimitError{Limit: LimitElements, Value: *count, Max: MaxListElements}
	}

	return nil
}

// trackPath follows the rules attrPath and subAttr of the grammar: a path is an attribute name, and a dot and an
// attribute name any number of times. pathNames is the number of names of the path that the last token ends.
func (l *limitScan) trackPath(kind int) {
	switch kind {
	case JsonQueryLexerATTRNAME:
		if l.afterDot {
			l.pathNames++
		} else {
			l.pathNames = 1
		}

		l.afterName, l.afterDot = true, false
	case tokDot:
		l.afterDot = l.afterName
		l.afterName = false

		if !l.afterDot {
			l.pathNames = 0
		}
	default:
		l.pathNames, l.afterName, l.afterDot = 0, false, false
	}
}
