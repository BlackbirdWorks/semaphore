package flagdef

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/blackbirdworks/semaphore/modules/core/evalcore"
	"github.com/blackbirdworks/semaphore/rules/parser"
)

// InlineRefusalPrefix starts the reason of a flag that uses segments that cannot be written into its rules.
const InlineRefusalPrefix = "the flag uses segments that an in-process provider cannot evaluate and that cannot " +
	"be written into its rules: "

// wrapBytes is what the parser adds around each replacement: the two parentheses that keep it in its place.
const wrapBytes = len("()")

// maxExponentSign is the longest text between the "e" and the digits of an exponent: one sign.
const maxExponentSign = 1

// firstGraphicAbove is the first rune above the C1 controls (U+0080 to U+009F).
const firstGraphicAbove = 0xA0

// ErrNotInlinable is wrapped by the error of [InternalFlag.InlineSegments]: its text says what stops the flag from
// being handed to an in-process client with the members of its segments written in the rules.
var ErrNotInlinable = errors.New("a segment cannot be written into the rules")

// ErrInlineBudget is wrapped (with [ErrNotInlinable]) by the error of a flag whose segments would take more bytes
// in its rules than the bytes it was given.
var ErrInlineBudget = errors.New("the members would take more bytes than the flag may hold")

// MemberLookup gives the members of a segment to write into a rule: the ids, or an error (wrapping [ErrNotInlinable])
// that says why the segment cannot be inlined.
type MemberLookup func(name string) ([]string, error)

// MemberListLookup gives the list of members of a segment, or an error (wrapping [ErrNotInlinable]) that says why the
// segment cannot be inlined.
type MemberListLookup func(name string) (*MemberList, error)

// inlineBudget counts the bytes written into the rules of one flag.
type inlineBudget struct {
	left, limit int
}

// MemberList is the text of the members of one segment, ready to be written into rules: sorted, quoted and joined once,
// shared by every rule of every flag that uses the segment. It is immutable.
type MemberList struct {
	// text is `"a","b"`, empty for a segment with no usable member.
	text string
}

// NewMemberList writes the ids as the list of a membership test: sorted, in the quoted form of the query language. The
// empty id is skipped (the relay never reads an empty attribute as an identifier). An id that cannot be written as
// it is refuses the list (the error wraps [ErrNotInlinable]). The slice is not changed.
func NewMemberList(ids []string) (*MemberList, error) {
	sorted := slices.Clone(ids)
	slices.Sort(sorted)

	var out strings.Builder

	for _, id := range sorted {
		if id == "" {
			continue
		}

		if !InlinableMember(id) {
			return nil, fmt.Errorf("%w: a member holds text that cannot be written into a rule as it is (a control "+
				"character, a quote, a backslash, invalid text) or is spelled as a number", ErrNotInlinable)
		}

		if out.Len() > 0 {
			_ = out.WriteByte(',')
		}

		_, _ = out.WriteString(`"` + id + `"`)
	}

	return &MemberList{text: out.String()}, nil
}

// size is the number of bytes that the list adds to a rule with an attribute of the given length: the test around it
// and the parentheses of the parser included, so the bytes counted are the bytes written.
func (l *MemberList) size(attribute string) int {
	if l.text == "" {
		return len(emptyMembership(attribute)) + wrapBytes
	}

	return len(attribute) + len(" in []") + len(l.text) + wrapBytes
}

// query is the query that holds when the attribute is one of the members. An empty list holds for no value.
func (l *MemberList) query(attribute string) string {
	if l.text == "" {
		return emptyMembership(attribute)
	}

	return attribute + " in [" + l.text + "]"
}

func emptyMembership(attribute string) string {
	return attribute + " pr and not (" + attribute + " pr)"
}

// InlineSegments returns the flag with every segment("name") term of its rules (and of the rules of its scheduled
// steps, nested steps too) replaced by the membership test of the attribute against the members of the segment,
// written as a rule of the plain query language that an in-process evaluator runs: `attr in ["a", "b"]`. The rules are
// rewritten through the parse tree of the query, see [parser.InlineSegments]; a rewritten query is on one line, as
// [Rule.GetTrimmedQuery] joins it.
//
// A flag is refused (the error wraps [ErrNotInlinable]) when it could be answered differently in process than on the
// relay: a JSON Logic query that uses a segment, a member that the query language cannot carry as it is (see
// [InlinableMember]), a segment of a nested attribute ("user.id"), a member that is spelled as a number (see
// [InlinableMember]), a rewritten rule that does not
// pass the limits of the query language, or more than maxBytes bytes written into the rules of the flag. A refusal is
// always safe, a wrong value is not. The flag it is called on is not changed, and the copy shares what it does not
// rewrite.
func (f *InternalFlag) InlineSegments(members MemberLookup, maxBytes int) (*InternalFlag, error) {
	inlined, _, err := f.InlineLists(func(name string) (*MemberList, error) {
		ids, err := members(name)
		if err != nil {
			return nil, err
		}

		return NewMemberList(ids)
	}, maxBytes)

	return inlined, err
}

// InlineLists is [InternalFlag.InlineSegments] for a caller that holds the lists of its segments, made once and shared
// by many flags. It also returns the bytes that the segments take in the rules of the flag. Past maxBytes the error
// wraps [ErrInlineBudget].
func (f *InternalFlag) InlineLists(members MemberListLookup, maxBytes int) (*InternalFlag, int, error) {
	budget := &inlineBudget{left: maxBytes, limit: maxBytes}

	inlined, err := f.withMembers(members, budget)
	if err != nil {
		return nil, 0, err
	}

	return inlined, budget.limit - budget.left, nil
}

func (b *inlineBudget) take(n int) error {
	b.left -= n
	if b.left < 0 {
		return fmt.Errorf("%w: %w: the flag would take more than %d bytes of ids in its rules",
			ErrNotInlinable, ErrInlineBudget, b.limit)
	}

	return nil
}

func (f *InternalFlag) withMembers(members MemberListLookup, budget *inlineBudget) (*InternalFlag, error) {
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

func inlineRules(rules []Rule, members MemberListLookup, budget *inlineBudget) ([]Rule, error) {
	out := slices.Clone(rules)

	for i := range out {
		rule := &out[i]
		if rule.Query == nil || !hasSegmentTerm(*rule.Query) {
			continue
		}

		if queryFormatOf(*rule.Query) == JSONLogicQueryFormat {
			return nil, fmt.Errorf("%w: a JSON Logic query that uses a segment", ErrNotInlinable)
		}

		// The text that is rewritten is the one that the relay compiles, joined on one line: the query grammar does not
		// read a line end where it needs a space.
		query, err := parser.InlineSegments(rule.GetTrimmedQuery(), func(name, attribute string) (string, error) {
			return inlineTerm(name, attribute, members, budget)
		})
		if err != nil {
			return nil, rewriteError(i, err)
		}

		// An in-process evaluator joins the lines of the text it is given again. A carriage return in a quoted value
		// comes out of the rewrite as a line end, which that join would turn into a space: another value.
		if evalcore.StrTrim(query) != query {
			return nil, fmt.Errorf("%w: rule %d holds a line end in a quoted value", ErrNotInlinable, i)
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

// rewriteError is the refusal of the rule at index that could not be rewritten. It never quotes the rule, which can
// hold ids: an error of the parser does, so only the refusals made here are passed on. A rule of a flag that the relay
// accepts can reach it, because a disabled rule is not validated.
func rewriteError(index int, err error) error {
	if errors.Is(err, ErrNotInlinable) {
		return fmt.Errorf("rewriting the rule: %w", err)
	}

	return fmt.Errorf("%w: rule %d is not accepted by the query language", ErrNotInlinable, index)
}

// inlineTerm is the text that replaces one segment term: the membership test of the attribute against the list.
func inlineTerm(name, attribute string, members MemberListLookup, budget *inlineBudget) (string, error) {
	if strings.Contains(attribute, ".") {
		return "", fmt.Errorf("%w: a segment of a nested attribute (the relay reads the parent object of a typed "+
			"context through its JSON form, a rule of the query language reads a map only)", ErrNotInlinable)
	}

	list, err := members(name)
	if err != nil {
		return "", err
	}

	// the bytes are taken before the text is made: a flag over its bound costs nothing more
	err = budget.take(list.size(attribute))
	if err != nil {
		return "", err
	}

	return list.query(attribute), nil
}

// InlinableMember tells whether a segment member can be written into a rule so that an in-process evaluator answers
// as the relay does. The set is an allow-list: a member qualifies only when
//   - every rune is printable text that the query lexer reads inside a quoted string as it is written (a graphic rune
//     other than the quote and the backslash, which the lexer reads as the start of an escape that the evaluator does
//     not unescape): no control character (the line feed is read as a different text by the parser, the carriage
//     return becomes a line feed), no format character, no invalid UTF-8;
//   - it is not spelled as a JSON number ("-?(0|[1-9][0-9]*)(.[0-9]+)?([eE][+-]?[0-9]+)?"): the relay reads the
//     identifier of a number of the context as its canonical digits ("42" for 42, 42.0 and 4.2e1; a number with a
//     fraction is no identifier), while the query language reads a number that is a [jsonkit.Number] as the text it was
//     written with and cannot read the other number types of the context at all, so a member that a number can be
//     would give another answer for some types of the context. It is refused.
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

	return !isNumberText(id)
}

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

// isNumberText reports whether the text is spelled as a JSON number ("-?(0|[1-9][0-9]*)(.[0-9]+)?([eE][+-]?[0-9]+)?"):
// a number of the context is a text of that form for the query language (the literal of a [jsonkit.Number]) and a
// canonical identifier for the relay (a whole number as digits, a number with a fraction no identifier).
func isNumberText(id string) bool {
	rest := strings.TrimPrefix(id, "-")

	switch {
	case rest == "":
		return false
	case rest[0] == '0':
		rest = rest[1:]
	case rest[0] >= '1' && rest[0] <= '9':
		rest = strings.TrimLeft(rest, "0123456789")
	default:
		return false
	}

	if after, found := strings.CutPrefix(rest, "."); found {
		trimmed := strings.TrimLeft(after, "0123456789")
		if len(trimmed) == len(after) {
			return false
		}

		rest = trimmed
	}

	if rest != "" && (rest[0] == 'e' || rest[0] == 'E') {
		exponent := strings.TrimPrefix(strings.TrimPrefix(rest[1:], "+"), "-")
		if len(rest[1:])-len(exponent) > maxExponentSign {
			return false
		}

		return exponent != "" && strings.Trim(exponent, "0123456789") == ""
	}

	return rest == ""
}
