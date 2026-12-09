package parser

import (
	"fmt"
	"strings"
	"unicode/utf8"

	"github.com/antlr4-go/antlr/v4"
)

// maxQuoted is the most bytes of a query, of a message or of a token that an error quotes.
const maxQuoted = 80

// firstErrorListener stops the lexer or the parser at the first syntax error, with a [stopSignal] that holds the error
// of the query. A query with a syntax error is refused whatever follows the error, so nothing is recovered, collected
// or formatted after it.
type firstErrorListener struct {
	*antlr.DefaultErrorListener

	rule string // the rule, for the quoted excerpt
	text string // the text that the lexer reads: the line and the column of the error are in it
}

func (l *firstErrorListener) SyntaxError(
	_ antlr.Recognizer,
	_ any,
	line, column int,
	msg string,
	_ antlr.RecognitionException,
) {
	panic(
		stopSignal{
			err: fmt.Errorf("%w %s: line %d:%d %s", errInvalidRule, l.excerpt(line, column), line, column, clip(msg)),
		},
	)
}

// excerpt quotes the rule when it is short, and else the bytes of the text around the position of the error, so that
// an error is never megabytes long.
func (l *firstErrorListener) excerpt(line, column int) string {
	if len(l.rule) <= maxQuoted*2 {
		return fmt.Sprintf("%q", l.rule)
	}

	return quoteAround(l.text, line, column)
}

// clip returns text cut to maxQuoted bytes, at a character boundary, with an ellipsis when it is cut.
func clip(text string) string {
	if len(text) <= maxQuoted {
		return text
	}

	end := maxQuoted
	for end > 0 && !utf8.RuneStart(text[end]) {
		end--
	}

	return text[:end] + "..."
}

// quoteAround quotes up to maxQuoted bytes of text around the position of the error, a 1-based line and a 0-based
// column in characters, with an ellipsis where the text goes on.
func quoteAround(text string, line, column int) string {
	offset := 0

	for ; line > 1; line-- {
		next := strings.IndexByte(text[offset:], '\n')
		if next < 0 {
			break
		}

		offset += next + 1
	}

	for ; column > 0 && offset < len(text); column-- {
		_, size := utf8.DecodeRuneInString(text[offset:])
		offset += size
	}

	start := max(offset-maxQuoted/2, 0)
	for start < len(text) && start > 0 && !utf8.RuneStart(text[start]) {
		start++
	}

	end := min(start+maxQuoted, len(text))
	for end > start && end < len(text) && !utf8.RuneStart(text[end]) {
		end--
	}

	quoted := fmt.Sprintf("%q", text[start:end])
	if start > 0 {
		quoted = "..." + quoted
	}

	if end < len(text) {
		quoted += "..."
	}

	return fmt.Sprintf("%s (%d bytes)", quoted, len(text))
}

func consumeTrailingWhitespace(tokens *antlr.CommonTokenStream) {
	for {
		tok := tokens.LT(1)
		if tok == nil || tok.GetTokenType() == antlr.TokenEOF {
			return
		}

		switch tok.GetTokenType() {
		case JsonQueryLexerSP, JsonQueryLexerNEWLINE:
			tokens.Consume()
		default:
			return
		}
	}
}

// normalizeRuleInput keeps pretty-printed and Windows rules parseable against
// a grammar where SP is a single space and NEWLINE is only '\n':
// CRLF becomes '\n', runs of spaces/tabs outside quotes collapse to one space,
// and leading/trailing whitespace is trimmed. Quoted strings are unchanged.
func normalizeRuleInput(rule string) string {
	rule = strings.ReplaceAll(rule, "\r\n", "\n")
	rule = strings.ReplaceAll(rule, "\r", "\n")

	var b strings.Builder
	b.Grow(len(rule))

	inString := false
	escape := false
	lastWasSpace := false

	for i := range len(rule) {
		cur := rule[i]
		if inString {
			_ = b.WriteByte(cur)

			if escape { //nolint:gocritic // the if chain is measurably faster than a switch in this per character loop
				escape = false
			} else if cur == '\\' {
				escape = true
			} else if cur == '"' {
				inString = false
			}

			lastWasSpace = false

			continue
		}

		if cur == '"' {
			inString = true

			_ = b.WriteByte(cur)

			lastWasSpace = false

			continue
		}

		if cur == ' ' || cur == '\t' {
			if !lastWasSpace {
				_ = b.WriteByte(' ')

				lastWasSpace = true
			}

			continue
		}

		lastWasSpace = false

		_ = b.WriteByte(cur)
	}

	return strings.TrimSpace(b.String())
}
