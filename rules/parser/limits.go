package parser

import (
	"errors"
	"fmt"
)

// The limits of a query. A query is input: it comes from a flag file in a bucket, and the cost of compiling it must be
// bounded before the lexer and the parser run. A stack overflow is a fatal error of the Go runtime and cannot be
// recovered, so the nesting limit is the only defence against it.
//
// The limits are far above what real queries need (the longest query of the repository's fixtures, docs and tests is
// a few hundred bytes with 3 levels of nesting, paths of 3 segments and lists of 100 elements; the biggest known
// real list holds 300,000 ids) and far below the point where the cost turns into an outage. The documentation of the
// query language lists them with the measured cost of the worst query at each limit.
const (
	// MaxQueryBytes is the longest query, in bytes. 8 MiB holds a list of 300,000 ids (4.5 MB) with a wide margin.
	MaxQueryBytes = 8 << 20
	// MaxNestingDepth is the deepest nesting of parentheses and brackets. The generated parser recurses once for
	// each level and the Go stack holds about 2,000,000 levels (1 GiB): 200 levels use about 0.5 MB.
	MaxNestingDepth = 200
	// MaxPathDepth is the most segments of an attribute path (a.b.c has 3). The cost of a path grows with the
	// square of its length in the generated parser.
	MaxPathDepth = 32
	// MaxListElements is the most elements in all the lists of one query. The parser recurses once for each element
	// of a list and the compiler keeps the elements: 500,000 elements use about 70 MB of stack and 350 MB of heap.
	MaxListElements = 500_000
	// MaxTokens is the most tokens outside lists: words (attributes, operators, numbers), string literals,
	// parentheses and other symbols. A comparison is 3 to 5 tokens, so this is about 10,000 terms. Every token costs
	// about 300 bytes of heap while the query is compiled.
	MaxTokens = 50_000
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
	// Value is the measured value of the query.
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

const (
	// hexDigits is the number of hexadecimal digits of a \u escape.
	hexDigits = 4
	// pairLen is the length of a backslash and the character that it escapes.
	pairLen = 2
	// tokensPerElement is the tokens of an element of a list and the comma after it.
	tokensPerElement = 2
)

// checkLimits refuses a query that exceeds a limit. It reads the text once, from the start to the end, and it keeps
// counters only: it allocates nothing but the error. It follows the lexer of the grammar, so that what the lexer reads
// as a string literal is not counted: a literal is a double quoted run of any characters, a backslash escapes one
// of `"\/bfnrt` or `u` and four hexadecimal digits, and a backslash followed by anything else ends the literal (the
// lexer fails there and goes on from the text after it). The grammar has no other quote, comment or regular
// expression syntax, so a single quote is an ordinary (invalid) symbol.
func checkLimits(rule string) error {
	if len(rule) > MaxQueryBytes {
		return &LimitError{Limit: LimitBytes, Value: len(rule), Max: MaxQueryBytes}
	}

	var scan limitScan

	for i := 0; i < len(rule); {
		char := rule[i]

		switch {
		case char == ' ' || char == '\t' || char == '\n' || char == '\r':
			i++
		case char == '"':
			i = skipString(rule, i+1)

			scan.token()
		case isWordByte(char):
			i = scan.word(rule, i)
		default:
			scan.symbol(char)

			i++
		}
	}

	return scan.err()
}

// limitScan holds the counters of checkLimits.
type limitScan struct {
	parens, brackets int // open parentheses and brackets
	depth            int // deepest nesting
	path             int // longest attribute path
	listTokens       int // tokens inside brackets
	tokens           int // tokens outside brackets
}

func (scan *limitScan) token() {
	if scan.brackets > 0 {
		scan.listTokens++
	} else {
		scan.tokens++
	}
}

func (scan *limitScan) symbol(char byte) {
	switch char {
	case '(':
		scan.parens++
	case '[':
		scan.brackets++
	case ')':
		scan.parens = max(scan.parens-1, 0)
	case ']':
		scan.brackets = max(scan.brackets-1, 0)
	}

	scan.depth = max(scan.depth, scan.parens+scan.brackets)
	scan.token()
}

// word reads a run of word bytes starting at i and returns the index after it. A word that starts with a letter is
// an attribute (or a keyword): its dots separate the segments of a path. A word that starts with a digit or a minus
// is a number or a version, whose dots are not segments.
func (scan *limitScan) word(rule string, i int) int {
	start := i
	dots := 0
	hyphens := 0

	for i < len(rule) && isWordByte(rule[i]) {
		switch rule[i] {
		case '.':
			dots++
		case '-':
			if i > start {
				hyphens++
			}
		}

		i++
	}

	if isLetter(rule[start]) {
		scan.path = max(scan.path, dots+1)
	}

	scan.token()

	// the lexer splits a run such as 1-1-1 into numbers and minus signs: each hyphen inside the run counts as a token,
	// so that a long run cannot pass as one
	for range hyphens {
		scan.token()
	}

	return i
}

// skipString returns the index after the string literal whose opening quote ends just before i. An unterminated
// literal runs to the end of the text.
func skipString(rule string, i int) int {
	for i < len(rule) {
		switch rule[i] {
		case '"':
			return i + 1
		case '\\':
			n := escapeLen(rule, i)
			if n == 0 {
				return i
			}

			i += n
		default:
			i++
		}
	}

	return len(rule)
}

// escapeLen is the length of the escape sequence that starts with the backslash at i, or 0 if it is not valid.
func escapeLen(rule string, i int) int {
	if i+1 >= len(rule) {
		return 0
	}

	switch rule[i+1] {
	case '"', '\\', '/', 'b', 'f', 'n', 'r', 't':
		return pairLen
	case 'u':
		if i+pairLen+hexDigits > len(rule) {
			return 0
		}

		for _, h := range []byte(rule[i+pairLen : i+pairLen+hexDigits]) {
			if !isHex(h) {
				return 0
			}
		}

		return pairLen + hexDigits
	}

	return 0
}

func (scan *limitScan) err() error {
	switch {
	case scan.depth > MaxNestingDepth:
		return &LimitError{Limit: LimitNesting, Value: scan.depth, Max: MaxNestingDepth}
	case scan.path > MaxPathDepth:
		return &LimitError{Limit: LimitPath, Value: scan.path, Max: MaxPathDepth}
	case (scan.listTokens+1)/tokensPerElement > MaxListElements:
		return &LimitError{Limit: LimitElements, Value: (scan.listTokens + 1) / tokensPerElement, Max: MaxListElements}
	case scan.tokens > MaxTokens:
		return &LimitError{Limit: LimitTokens, Value: scan.tokens, Max: MaxTokens}
	}

	return nil
}

func isLetter(c byte) bool { return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' }

func isHex(c byte) bool { return c >= '0' && c <= '9' || c >= 'a' && c <= 'f' || c >= 'A' && c <= 'F' }

// isWordByte reports whether c can be part of an attribute, a keyword, a number or a version.
func isWordByte(c byte) bool {
	return isLetter(c) || c >= '0' && c <= '9' || c == '_' || c == ':' || c == '-' || c == '.'
}
