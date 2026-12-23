package parser

import (
	"errors"
	"fmt"
	"strings"

	"github.com/antlr4-go/antlr/v4"
)

// ErrInlineRefused is wrapped by the error of [InlineSegments] when the replacement of a segment refuses to be
// inlined.
var ErrInlineRefused = errors.New("the segment cannot be inlined")

// inlineSpan is the text that replaces the runes start to stop (both included) of the rule.
type inlineSpan struct {
	text        string
	start, stop int
}

// InlineSegments returns the rule with each segment("name") term replaced by the term that the replace function
// gives for the segment: it is called with the name and the text of the attribute of the term, and returns the text of
// a query that holds in the same cases (the membership test of the segment written as an ordinary comparison). The
// terms are found in the parse tree of the rule, the same tree that [NewEvaluator] compiles, and the text of each term
// is replaced by position: no text is searched for. The replacement is wrapped in parentheses, so it keeps its place in
// "and", "or" and "not". A rule without segment terms is returned as it is, and so is the rule when replace returns an
// error, which is returned with it. The text that is returned is the rule as the parser reads it (the line ends and the
// blanks are normalised the way the parser does).
func InlineSegments(rule string, replace func(name, attribute string) (string, error)) (string, error) {
	err := checkLength(rule)
	if err != nil {
		return rule, err
	}

	text, hasSegments, err := scanSegments(rule)
	if err != nil {
		return rule, err
	}

	if !hasSegments {
		return rule, nil
	}

	text = normalizeRuleInput(text)

	parsed, err := parseRuleText(rule, text)
	if err != nil {
		return rule, err
	}

	var spans []inlineSpan

	err = collectSegmentSpans(parsed.tree, replace, &spans)
	if err != nil {
		return rule, err
	}

	runes := []rune(text)

	var out strings.Builder

	last := 0

	for _, span := range spans {
		if span.start < last || span.stop >= len(runes) {
			return rule, fmt.Errorf("%w: a term of the rule is out of place", ErrInlineRefused)
		}

		_, _ = out.WriteString(string(runes[last:span.start]))
		_, _ = out.WriteString(span.text)

		last = span.stop + 1
	}

	_, _ = out.WriteString(string(runes[last:]))

	return out.String(), nil
}

func collectSegmentSpans(
	tree antlr.Tree, replace func(name, attribute string) (string, error), spans *[]inlineSpan,
) error {
	if ctx, name, ok := segmentTermOf(tree); ok {
		replacement, err := replace(name, ctx.AttrPath().GetText())
		if err != nil {
			return err
		}

		*spans = append(*spans, inlineSpan{
			start: ctx.GetStart().GetStart(), stop: ctx.GetStop().GetStop(), text: "(" + replacement + ")",
		})

		return nil
	}

	for _, child := range tree.GetChildren() {
		err := collectSegmentSpans(child, replace, spans)
		if err != nil {
			return err
		}
	}

	return nil
}

// segmentTermOf tells whether the node is the comparison that stands for a segment() term, and the name of the segment.
func segmentTermOf(tree antlr.Tree) (*CompareExpContext, string, bool) {
	ctx, ok := tree.(*CompareExpContext)
	if !ok || ctx.op.GetTokenType() != JsonQueryParserIN {
		return nil, "", false
	}

	literal, isString := ctx.Value().(*StringContext)
	if !isString {
		return nil, "", false
	}

	name, isSegment := segmentName(getString(literal.GetText()))

	return ctx, name, isSegment
}
