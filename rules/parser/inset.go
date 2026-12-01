package parser

import (
	"github.com/antlr4-go/antlr/v4"

	"github.com/blackbirdworks/semaphore/rules/parser/internal/hashset"
)

// packStrings packs the STRING tokens (quotes stripped like getString) into a hash set, or returns nil when the
// list is too large for 32 bit offsets.
func packStrings(tokens []antlr.Token, src *sourceText) *hashset.StrSet {
	if text, ok := src.ascii(tokens[0]); ok {
		// ASCII input: rune indexes are byte indexes, so slice the source
		// text and copy once instead of one GetText allocation per element.
		total := 0
		for _, t := range tokens {
			total += max(t.GetStop()-t.GetStart()-1, 0)
		}

		var builder hashset.StrBuilder
		if !builder.Init(len(tokens), total) {
			return nil
		}

		for _, t := range tokens {
			builder.Add(getString(text[t.GetStart() : t.GetStop()+1]))
		}

		return builder.Build()
	}

	strs := make([]string, len(tokens))
	total := 0

	for i, t := range tokens {
		strs[i] = getString(t.GetText())
		total += len(strs[i])
	}

	var builder hashset.StrBuilder
	if !builder.Init(len(tokens), total) {
		return nil
	}

	for _, v := range strs {
		builder.Add(v)
	}

	return builder.Build()
}

// sourceText gives the rule text the lexer read, once per compile.
type sourceText struct {
	// seg is set when the rule has segment() terms.
	seg  *segmentCompiler
	text string
	// maxPath is the most segments of an attribute path of the rule.
	maxPath int
	done    bool
	isASCII bool
}

// ascii returns the whole rule text if every character is one byte, so token
// rune indexes can slice it.
func (s *sourceText) ascii(t antlr.Token) (string, bool) {
	if !s.done {
		s.done = true
		if cs := t.GetInputStream(); cs != nil && cs.Size() > 0 {
			s.text = cs.GetText(0, cs.Size()-1)
			s.isASCII = len(s.text) == cs.Size()
		}
	}

	return s.text, s.isASCII
}
