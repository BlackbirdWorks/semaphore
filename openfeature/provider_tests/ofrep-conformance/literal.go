package ofrepconformance

import (
	"encoding/json/jsontext"
	"fmt"

	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

// literal is one JSON value of a document that is checked against the OpenAPI document: an object is a
// map[string]any, an array a []any, a string, a bool, nil, and a number a [jsonkit.Number], the digits as they were
// written (the checks of the schema compare them exactly). Each kind is read by the stock decoder; this method only
// picks the kind. A repeated member replaces the earlier one, whatever its kind.
type literal struct{ value any }

// UnmarshalJSON reads one value.
func (l *literal) UnmarshalJSON(data []byte) error {
	var err error

	switch jsontext.Value(data).Kind() {
	case jsontext.KindBeginObject:
		l.value, err = readAs(data, func(members map[string]literal) any {
			object := make(map[string]any, len(members))
			for name, member := range members {
				object[name] = member.value
			}

			return object
		})
	case jsontext.KindBeginArray:
		l.value, err = readAs(data, func(elems []literal) any {
			list := make([]any, len(elems))
			for i, elem := range elems {
				list[i] = elem.value
			}

			return list
		})
	case jsontext.KindNumber:
		l.value = jsonkit.Number(data)
	case jsontext.KindString:
		l.value, err = readAs(data, func(text string) any { return text })
	case jsontext.KindTrue:
		l.value = true
	case jsontext.KindFalse:
		l.value = false
	case jsontext.KindInvalid, jsontext.KindNull, jsontext.KindEndObject, jsontext.KindEndArray:
		l.value = nil
	}

	return err
}

// readAs reads data into a T with the stock decoder and returns what build makes of it.
func readAs[T any](data []byte, build func(T) any) (any, error) {
	var parsed T

	err := jsonkit.Unmarshal(data, &parsed)
	if err != nil {
		return nil, fmt.Errorf("read value: %w", err)
	}

	return build(parsed), nil
}
