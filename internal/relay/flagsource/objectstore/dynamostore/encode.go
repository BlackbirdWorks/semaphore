package dynamostore

import (
	"bytes"
	"encoding/json/jsontext"
	"maps"
	"slices"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

// maxDepth bounds the nesting of lists and maps (DynamoDB itself allows 32 levels).
const maxDepth = 64

// writer writes JSON and remembers that a value was refused: after the first refusal it writes nothing.
type writer struct {
	enc    *jsontext.Encoder
	failed bool
	ok     bool
}

// encode is the JSON of an attribute value, and false for a value that JSON cannot hold.
//
//   - S is a string, N is a number with the literal DynamoDB sent (never parsed as a float), BOOL and NULL are
//     themselves, L is an array and M is an object with its names in order.
//   - SS and NS (sets) are arrays, sorted, because a set has no order.
//   - B and BS (binary) are refused: JSON has no bytes, and any encoding of them would be a choice the flag format
//     does not know.
func encode(value types.AttributeValue, depth int) (jsontext.Value, bool) {
	var buf bytes.Buffer

	out := &writer{enc: jsontext.NewEncoder(&buf, jsonkit.Wire())}
	out.value(value, depth)

	return jsontext.Value(bytes.TrimRight(buf.Bytes(), "\n")), out.ok
}

func (w *writer) token(tok jsontext.Token) {
	if !w.failed && w.enc.WriteToken(tok) != nil {
		w.failed = true
	}
}

func (w *writer) raw(val jsontext.Value) {
	if !w.failed && w.enc.WriteValue(val) != nil {
		w.failed = true
	}
}

func (w *writer) value(value types.AttributeValue, depth int) {
	w.write(value, depth)

	w.ok = !w.failed
}

func (w *writer) write(value types.AttributeValue, depth int) {
	if depth > maxDepth {
		w.failed = true

		return
	}

	switch val := value.(type) {
	case *types.AttributeValueMemberS:
		w.token(jsontext.String(val.Value))
	case *types.AttributeValueMemberN:
		w.raw(jsontext.Value(val.Value))
	case *types.AttributeValueMemberBOOL:
		w.token(jsontext.Bool(val.Value))
	case *types.AttributeValueMemberNULL:
		w.token(jsontext.Null)
	case *types.AttributeValueMemberSS:
		w.stringSet(val.Value)
	case *types.AttributeValueMemberNS:
		w.numberSet(val.Value)
	case *types.AttributeValueMemberL:
		w.list(val.Value, depth)
	case *types.AttributeValueMemberM:
		w.object(val.Value, depth)
	default:
		// B, BS and a type that a later version of the service adds
		w.failed = true
	}
}

func (w *writer) stringSet(items []string) {
	w.token(jsontext.BeginArray)

	for _, item := range slices.Sorted(slices.Values(items)) {
		w.token(jsontext.String(item))
	}

	w.token(jsontext.EndArray)
}

func (w *writer) numberSet(items []string) {
	w.token(jsontext.BeginArray)

	for _, item := range slices.Sorted(slices.Values(items)) {
		w.raw(jsontext.Value(item))
	}

	w.token(jsontext.EndArray)
}

func (w *writer) list(items []types.AttributeValue, depth int) {
	w.token(jsontext.BeginArray)

	for _, item := range items {
		w.write(item, depth+1)
	}

	w.token(jsontext.EndArray)
}

func (w *writer) object(members map[string]types.AttributeValue, depth int) {
	w.token(jsontext.BeginObject)

	for _, name := range slices.Sorted(maps.Keys(members)) {
		w.token(jsontext.String(name))
		w.write(members[name], depth+1)
	}

	w.token(jsontext.EndObject)
}
