package flagdef

import (
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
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
// steps) replaced by the membership test of the attribute against the members of the segment, written as a rule of the
// plain query language that an in-process evaluator runs: `attr in ["a", "b"]`. The rules are rewritten through the
// parse tree of the query, see [parser.InlineSegments]. A JSON Logic query that uses a segment is refused. The flag it
// is called on is not changed, and the copy shares what it does not rewrite.
func (f *InternalFlag) InlineSegments(members MemberLookup) (*InternalFlag, error) {
	out := *f

	rules, err := inlineRules(f.Rules, members)
	if err != nil {
		return nil, err
	}

	out.Rules = rules

	if f.Scheduled != nil {
		steps := slices.Clone(*f.Scheduled)

		for i := range steps {
			stepRules, stepErr := inlineRules(steps[i].Rules, members)
			if stepErr != nil {
				return nil, stepErr
			}

			steps[i].Rules = stepRules
		}

		out.Scheduled = &steps
	}

	return &out, nil
}

func inlineRules(rules *[]Rule, members MemberLookup) (*[]Rule, error) {
	if rules == nil {
		return nil, nil //nolint:nilnil // no rules is not an error
	}

	out := slices.Clone(*rules)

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

			return membershipQuery(attribute, ids)
		})
		if err != nil {
			return nil, fmt.Errorf("rewriting the rule: %w", err)
		}

		rule.Query = &query
		rule.Resolved = nil
	}

	return &out, nil
}

// membershipQuery is the query that holds when the attribute is one of the ids, as the relay answers a segment term:
// the attribute is an identifier when it is a non-empty string or a whole number (written in decimal), so a member
// that is a whole number is also tested as a number. An empty segment holds for no value.
func membershipQuery(attribute string, ids []string) (string, error) {
	var (
		texts   = make([]string, 0, len(ids))
		numbers = make([]string, 0, len(ids))
	)

	for _, id := range ids {
		if id == "" {
			continue // the relay never reads an empty attribute as an identifier
		}

		// The evaluator of the query language reads a quoted text as it is written, with no escape: a text that holds a
		// quote or a backslash cannot be written so that it means the member, and the parser reads a carriage return
		// as a line feed.
		if strings.ContainsAny(id, "\"\\\r") || !utf8.ValidString(id) {
			return "", fmt.Errorf("%w: a member holds a quote, a backslash, a carriage return or invalid text",
				ErrNotInlinable)
		}

		texts = append(texts, `"`+id+`"`)

		value, parseErr := strconv.ParseInt(id, 10, 64)
		if parseErr == nil && strconv.FormatInt(value, 10) == id {
			if value < minInt32 || value > maxInt32 {
				return "", fmt.Errorf("%w: a member is a number outside the 32-bit range", ErrNotInlinable)
			}

			numbers = append(numbers, id)
		}
	}

	if len(texts) == 0 {
		return attribute + " pr and not (" + attribute + " pr)", nil
	}

	var query strings.Builder

	_, _ = query.WriteString(attribute + " in [" + strings.Join(texts, ",") + "]")
	// A list of numbers holds no negative number and does not match a number that the client decoded as a float, so
	// each is a comparison. The comparison with a whole number also holds for a number with a fraction (42.5 equals
	// 42), which the relay does not read as an identifier: the two other comparisons leave it out.
	for _, id := range numbers {
		_, _ = query.WriteString(" or (" + attribute + " eq " + id)
		_, _ = query.WriteString(" and not (" + attribute + " gt " + id + ".0)")
		_, _ = query.WriteString(" and not (" + attribute + " lt " + id + ".0))")
	}

	return query.String(), nil
}
