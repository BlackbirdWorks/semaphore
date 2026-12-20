package parser

import (
	"github.com/antlr4-go/antlr/v4"
)

// NumberLiterals returns the number literals of a rule as written, in order: an integer (with its sign and its
// exponent) or a float. It reads the rule with the lexer of the grammar, so a digit that is part of an attribute
// name (`sku-3000000000`, `a:3`, `a.b-3.c`) or of a version literal (`1.2.3000000000`) is no number. A rule the
// lexer cannot read returns what was read before the failure.
func NumberLiterals(rule string) []string {
	lexer := NewJsonQueryLexer(antlr.NewInputStream(rule))
	lexer.RemoveErrorListeners()

	var tokens []antlr.Token

	for tok := lexer.NextToken(); tok.GetTokenType() != antlr.TokenEOF; tok = lexer.NextToken() {
		tokens = append(tokens, tok)
	}

	var out []string

	for i := 0; i < len(tokens); i++ {
		switch tokens[i].GetTokenType() {
		case JsonQueryLexerDOUBLE:
			out = append(out, signed(tokens, i)+tokens[i].GetText())
		case JsonQueryLexerINT:
			text := signed(tokens, i) + tokens[i].GetText()

			if next := i + 1; next < len(tokens) && tokens[next].GetTokenType() == JsonQueryLexerEXP &&
				tokens[next].GetStart() == tokens[i].GetStop()+1 {
				text += tokens[next].GetText()
				i = next
			}

			out = append(out, text)
		}
	}

	return out
}

// signed returns "-" when the token before tokens[i] is a minus sign that touches it.
func signed(tokens []antlr.Token, i int) string {
	if i > 0 && tokens[i-1].GetText() == "-" && tokens[i-1].GetStop()+1 == tokens[i].GetStart() {
		return "-"
	}

	return ""
}
