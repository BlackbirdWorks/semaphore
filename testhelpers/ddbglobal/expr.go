package ddbglobal

import (
	"errors"
	"fmt"
	"maps"
	"math/big"
	"regexp"
	"strings"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// itemKey is the key of an item: its partition key and sort key.
type itemKey struct{ pk, sk string }

var errUnsupported = errors.New("ddbglobal: expression not supported")

func text(value types.AttributeValue) string {
	switch got := value.(type) {
	case *types.AttributeValueMemberS:
		return got.Value
	case *types.AttributeValueMemberN:
		return got.Value
	}

	return ""
}

func number(value types.AttributeValue) (*big.Rat, bool) {
	got, ok := value.(*types.AttributeValueMemberN)
	if !ok {
		return nil, false
	}

	return new(big.Rat).SetString(got.Value)
}

// scope resolves the placeholders of one request.
type scope struct {
	names  map[string]string
	values map[string]types.AttributeValue
}

func (s scope) name(token string) (string, error) {
	got, ok := s.names[token]
	if !ok {
		return "", fmt.Errorf("%w: undefined name %s", errUnsupported, token)
	}

	return got, nil
}

func undefinedValue(token string) error {
	return fmt.Errorf("%w: undefined value %s", errUnsupported, token)
}

var (
	notExists = regexp.MustCompile(`^attribute_not_exists\((#\w+)\)$`)
	compare   = regexp.MustCompile(`^(#\w+) (<=|<|>=|>|=) (:\w+)$`)
)

// holds evaluates a condition of "A OR B" atoms (the shapes of the usage exporter) against an item (nil: none).
func (s scope) holds(condition string, held Item) (bool, error) {
	for atom := range strings.SplitSeq(condition, " OR ") {
		ok, err := s.atom(strings.TrimSpace(atom), held)
		if err != nil || ok {
			return ok, err
		}
	}

	return false, nil
}

// atom is one term of the OR: a comparison, attribute_not_exists, or a parenthesised group of those joined by AND.
func (s scope) atom(atom string, held Item) (bool, error) {
	if inner, grouped := strings.CutPrefix(atom, "("); grouped && strings.HasSuffix(inner, ")") {
		for part := range strings.SplitSeq(strings.TrimSuffix(inner, ")"), " AND ") {
			holds, err := s.term(strings.TrimSpace(part), held)
			if err != nil || !holds {
				return false, err
			}
		}

		return true, nil
	}

	return s.term(atom, held)
}

func (s scope) term(atom string, held Item) (bool, error) {
	if parts := notExists.FindStringSubmatch(atom); parts != nil {
		name, err := s.name(parts[1])
		if err != nil {
			return false, err
		}

		_, has := held[name]

		return !has, nil
	}

	parts := compare.FindStringSubmatch(atom)
	if parts == nil {
		return false, fmt.Errorf("%w: %q", errUnsupported, atom)
	}

	name, err := s.name(parts[1])
	if err != nil {
		return false, err
	}

	want, defined := s.values[parts[3]]
	if !defined {
		return false, undefinedValue(parts[3])
	}

	have, ok := held[name]
	if !ok {
		return false, nil
	}

	if str, isStr := have.(*types.AttributeValueMemberS); isStr && parts[2] == "=" {
		other, isText := want.(*types.AttributeValueMemberS)

		return isText && other.Value == str.Value, nil
	}

	left, okL := number(have)
	right, okR := number(want)

	if !okL || !okR {
		return false, nil
	}

	return order(left.Cmp(right), parts[2]), nil
}

func order(cmp int, op string) bool {
	switch op {
	case "<=":
		return cmp <= 0
	case "<":
		return cmp < 0
	case ">=":
		return cmp >= 0
	case ">":
		return cmp > 0
	}

	return cmp == 0
}

var (
	setClause = regexp.MustCompile(`^(#\w+) = (:\w+)$`)
	addClause = regexp.MustCompile(`^(#\w+) (:\w+)$`)
)

// spareAttrs is the room that an update makes in a copy of an item for the attributes it adds.
const spareAttrs = 4

// apply runs an update expression of SET, ADD and REMOVE clauses on a copy of the item.
func (s scope) apply(expression string, held Item) (Item, error) {
	out := make(Item, len(held)+spareAttrs)
	maps.Copy(out, held)

	for _, part := range splitClauses(expression) {
		verb, rest, _ := strings.Cut(part, " ")

		for clause := range strings.SplitSeq(rest, ",") {
			err := s.clause(out, verb, strings.TrimSpace(clause))
			if err != nil {
				return nil, err
			}
		}
	}

	return out, nil
}

var verbStart = regexp.MustCompile(`(?:^| )(SET|ADD|REMOVE) `)

func splitClauses(expression string) []string {
	spots := verbStart.FindAllStringIndex(expression, -1)
	out := make([]string, 0, len(spots))

	for i, spot := range spots {
		end := len(expression)
		if i+1 < len(spots) {
			end = spots[i+1][0]
		}

		out = append(out, strings.TrimSpace(expression[spot[0]:end]))
	}

	return out
}

func (s scope) clause(out Item, verb, clause string) error {
	switch verb {
	case "SET":
		return s.set(out, clause)
	case "ADD":
		return s.add(out, clause)
	case "REMOVE":
		name, err := s.name(clause)
		delete(out, name)

		return err
	}

	return fmt.Errorf("%w: %s", errUnsupported, verb)
}

func (s scope) set(out Item, clause string) error {
	parts := setClause.FindStringSubmatch(clause)
	if parts == nil {
		return fmt.Errorf("%w: %q", errUnsupported, clause)
	}

	name, err := s.name(parts[1])
	if err != nil {
		return err
	}

	value, defined := s.values[parts[2]]
	if !defined {
		return undefinedValue(parts[2])
	}

	out[name] = value

	return nil
}

func (s scope) add(out Item, clause string) error {
	parts := addClause.FindStringSubmatch(clause)
	if parts == nil {
		return fmt.Errorf("%w: %q", errUnsupported, clause)
	}

	name, err := s.name(parts[1])
	if err != nil {
		return err
	}

	value, defined := s.values[parts[2]]
	if !defined {
		return undefinedValue(parts[2])
	}

	add, okAdd := number(value)
	if !okAdd {
		return fmt.Errorf("%w: ADD of a non number", errUnsupported)
	}

	sum := new(big.Rat)
	if have, ok := number(out[name]); ok {
		sum.Set(have)
	}

	sum.Add(sum, add)
	out[name] = &types.AttributeValueMemberN{Value: sum.FloatString(0)}

	return nil
}
