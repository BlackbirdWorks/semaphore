package flagdef

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/blackbirdworks/semaphore/rules/parser"
)

// ErrNotInlinable is wrapped by the error of [InternalFlag.InlineSegments]: its text says what stops the flag from
// being handed to an in-process client with the members of its segments written in the rules.
var ErrNotInlinable = errors.New("a segment cannot be written into the rules")

// InlineRefusalPrefix starts the reason of a flag that uses segments that cannot be written into its rules.
const InlineRefusalPrefix = "the flag uses segments that an in-process provider cannot evaluate and that cannot " +
	"be written into its rules: "

// MemberLookup gives the members of a segment to write into a rule: the ids, or an error (wrapping [ErrNotInlinable])
// that says why the segment cannot be inlined.
type MemberLookup func(name string) ([]string, error)

// InlineSegments returns the flag with every segment("name") term of its rules (and of the rules of its scheduled
// steps, nested steps too) replaced by the membership test of the attribute against the members of the segment,
// written as a rule of the plain query language that an in-process evaluator runs: `attr in ["a", "b"]`. The rules are
// rewritten through the parse tree of the query, see [parser.InlineSegments].
//
// A flag is refused (the error wraps [ErrNotInlinable]) when it could be answered differently in process than on the
// relay: a JSON Logic query that uses a segment, a member that the query language cannot carry as it is (see
// [InlinableMember]), a member that reads as a whole number (see [InlinableMember]), a rewritten rule that does not
// pass the limits of the query language, or more than maxBytes bytes written into the rules of the flag. A refusal is
// always safe, a wrong value is not. The flag it is called on is not changed, and the copy shares what it does not
// rewrite.
func (f *InternalFlag) InlineSegments(members MemberLookup, maxBytes int) (*InternalFlag, error) {
	budget := &inlineBudget{left: maxBytes, limit: maxBytes}

	return f.withMembers(members, budget)
}

// inlineBudget counts the bytes written into the rules of one flag.
type inlineBudget struct {
	left, limit int
}

func (b *inlineBudget) take(n int) error {
	b.left -= n
	if b.left < 0 {
		return fmt.Errorf("%w: the flag would take more than %d bytes of ids in its rules", ErrNotInlinable, b.limit)
	}

	return nil
}

func (f *InternalFlag) withMembers(members MemberLookup, budget *inlineBudget) (*InternalFlag, error) {
	out := *f

	if f.Rules != nil {
		rules, err := inlineRules(*f.Rules, members, budget)
		if err != nil {
			return nil, err
		}

		out.Rules = &rules
	}

	if f.Scheduled != nil {
		steps := slices.Clone(*f.Scheduled)

		for i := range steps {
			inlined, err := steps[i].InternalFlag.withMembers(members, budget)
			if err != nil {
				return nil, err
			}

			steps[i].InternalFlag = *inlined
		}

		out.Scheduled = &steps
	}

	return &out, nil
}

func inlineRules(rules []Rule, members MemberLookup, budget *inlineBudget) ([]Rule, error) {
	out := slices.Clone(rules)

	for i := range out {
		rule := &out[i]
		if rule.Query == nil || !hasSegmentTerm(*rule.Query) {
			continue
		}

		if queryFormatOf(*rule.Query) == JSONLogicQueryFormat {
			return nil, fmt.Errorf("%w: a JSON Logic query that uses a segment", ErrNotInlinable)
		}

		query, err := parser.InlineSegments(*rule.Query, func(name, attribute string) (string, error) {
			ids, lookupErr := members(name)
			if lookupErr != nil {
				return "", lookupErr
			}

			text, textErr := membershipQuery(attribute, ids)
			if textErr != nil {
				return "", textErr
			}

			return text, budget.take(len(text))
		})
		if err != nil {
			return nil, fmt.Errorf("rewriting the rule: %w", err)
		}

		// The rewritten rule must pass what the evaluator of the query language checks (its limits), so a client never
		// gets a rule that it refuses. The reason never quotes the rule.
		_, compileErr := parser.NewEvaluator(query)
		if compileErr != nil {
			if errors.Is(compileErr, parser.ErrQueryLimit) {
				return nil, fmt.Errorf("%w: the rewritten rule is over a limit of the query language: %w",
					ErrNotInlinable, compileErr)
			}

			return nil, fmt.Errorf("%w: the rewritten rule is not accepted by the query language", ErrNotInlinable)
		}

		rule.Query = &query
		rule.Resolved = nil
	}

	return out, nil
}

// InlinableMember tells whether a segment member can be written into a rule so that an in-process evaluator answers
// as the relay does. The set is an allow-list: a member qualifies only when
//   - every rune is printable text that the query lexer reads inside a quoted string as it is written (a graphic rune
//     other than the quote and the backslash, which the lexer reads as the start of an escape that the evaluator does
//     not unescape): no control character (the line feed is read as a different text by the parser, the carriage
//     return becomes a line feed), no format character, no invalid UTF-8;
//   - it is not a whole number in decimal ("-?[1-9][0-9]*" or "0"): the relay reads the identifier of any number type
//     of the context as that text (all integer widths, whole floats), and the numeric comparisons of the query language
//     do not read all of them (uint64, float32, ...), so a member that a number can be would give another answer for
//     some Go types of the context. It is refused.
//
// The empty member is no identifier and is skipped by the caller, not refused.
func InlinableMember(id string) bool {
	if id == "" || !utf8.ValidString(id) {
		return false
	}

	for _, r := range id {
		if !inlinableRune(r) {
			return false
		}
	}

	return !isWholeNumber(id)
}

// firstGraphicAbove is the first rune above the C1 controls (U+0080 to U+009F).
const firstGraphicAbove = 0xA0

// inlinableRune is the allow-list of the runes: printable ASCII except the quote and the backslash, and the graphic
// runes above the C1 controls.
func inlinableRune(r rune) bool {
	switch {
	case r == '"' || r == '\\':
		return false
	case r >= ' ' && r <= '~':
		return true
	case r < firstGraphicAbove:
		return false
	case r == utf8.RuneError:
		return false
	default:
		return unicode.IsGraphic(r)
	}
}

// isWholeNumber reports whether the text is a whole number as the relay writes the identifier of a number.
func isWholeNumber(id string) bool {
	digits := strings.TrimPrefix(id, "-")
	if digits == "" || strings.Trim(digits, "0123456789") != "" {
		return false
	}

	return digits == "0" && id == "0" || digits[0] != '0'
}

// membershipQuery is the query that holds when the attribute is one of the ids, as the relay answers a segment term.
// An empty segment holds for no value.
func membershipQuery(attribute string, ids []string) (string, error) {
	texts := make([]string, 0, len(ids))

	for _, id := range ids {
		if id == "" {
			continue // the relay never reads an empty attribute as an identifier
		}

		if !InlinableMember(id) {
			return "", fmt.Errorf("%w: a member holds text that cannot be written into a rule as it is (a control "+
				"character, a quote, a backslash, invalid text) or is a whole number", ErrNotInlinable)
		}

		texts = append(texts, `"`+id+`"`)
	}

	if len(texts) == 0 {
		return attribute + " pr and not (" + attribute + " pr)", nil
	}

	return attribute + " in [" + strings.Join(texts, ",") + "]", nil
}
