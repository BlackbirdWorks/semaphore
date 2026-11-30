package semaphore

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/blackbirdworks/semaphore/exporter"
)

// DefaultCollectorMaxEvents is the default largest number of events in one request of the data collector. An official
// provider flushes at 10000 pending events and keeps at most twice that after a failed flush: no official client
// sends more.
const DefaultCollectorMaxEvents = 20000

// tooManyEventsError is the error of a request that holds more events than the limit.
type tooManyEventsError struct {
	limit int
}

func (e *tooManyEventsError) Error() string {
	return fmt.Sprintf("too many events in the request: the limit is %d", e.limit)
}

// boundedEvents is the list of events of a request. It counts the elements of the array before it decodes them, and
// stops counting at the first element past the limit: a body of millions of tiny events never becomes millions of
// events, and nothing of an array that is over the limit is decoded.
type boundedEvents struct {
	items []collectedEvent
	// present says that the request had an array of events, empty or not.
	present bool
	limit   int
}

// UnmarshalJSON decodes a JSON array of objects, and refuses an array of more than the limit. The array has been
// checked to be valid JSON by the decoder that calls it.
func (b *boundedEvents) UnmarshalJSON(data []byte) error {
	count, over := countElements(data, b.limit)
	if over {
		return &tooManyEventsError{limit: b.limit}
	}

	if count == 0 && !isArray(data) {
		// null, or not an array: the generic decoder answers as it always did
		return b.decodeOther(data)
	}

	items, ok := scanEvents(bytes.TrimSpace(data), count)
	if !ok {
		// an element is not an object, or a number is out of range: the generic decoder says what it said
		return b.decodeOther(data)
	}

	b.items, b.present = items, true

	return nil
}

// decodeOther decodes the value as the generic decoder does, to get its refusal of a value that is not an array of
// objects. A value that it takes is null, which is no events.
func (b *boundedEvents) decodeOther(data []byte) error {
	var generic []map[string]any

	err := json.Unmarshal(data, &generic)
	if err != nil {
		return namedAsRequest(err)
	}

	if generic != nil {
		return errEventsUndecodable
	}

	return nil
}

// isArray says whether the JSON value is an array.
func isArray(data []byte) bool {
	data = bytes.TrimSpace(data)

	return len(data) > 0 && data[0] == '['
}

// countElements returns the number of elements of the JSON array, and true when it holds more than limit (then the
// count is not final: it stops at the first element past the limit). It reads the bytes once and allocates nothing. A
// value that is not an array holds none.
func countElements(data []byte, limit int) (int, bool) {
	data = bytes.TrimSpace(data)
	if len(data) < 2 || data[0] != '[' {
		return 0, false
	}

	var counter elementCounter

	for _, char := range data[1:] {
		if counter.inString {
			counter.stringChar(char)

			continue
		}

		if char == ']' && counter.depth == 0 {
			break
		}

		counter.structureChar(char)

		if counter.elements > limit {
			return counter.elements, true
		}
	}

	return counter.elements, false
}

// elementCounter is the state of the count of the elements of a JSON array: the depth of the nesting inside an
// element, whether a string is open (and its last character was a backslash), and whether the current element was
// counted already.
type elementCounter struct {
	elements int
	depth    int
	inString bool
	escaped  bool
	counted  bool
}

// stringChar moves the counter over a character inside a string.
func (c *elementCounter) stringChar(char byte) {
	switch {
	case c.escaped:
		c.escaped = false
	case char == '\\':
		c.escaped = true
	case char == '"':
		c.inString = false
	}
}

// structureChar moves the counter over a character outside a string. The first character of an element, at the
// depth of the array, counts it.
func (c *elementCounter) structureChar(char byte) {
	switch char {
	case ' ', '\t', '\r', '\n':
		return
	case ',':
		if c.depth == 0 {
			c.counted = false
		}

		return
	case ']', '}':
		c.depth--

		return
	}

	if c.depth == 0 && !c.counted {
		c.counted = true
		c.elements++
	}

	switch char {
	case '"':
		c.inString = true
	case '[', '{':
		c.depth++
	}
}

// namedAsRequest gives an error of a value of the events the name that the decoder gave it when the request was decoded
// as a whole (the struct and the path of the field), so the text of a refusal is what it always was.
func namedAsRequest(err error) error {
	var typeErr *json.UnmarshalTypeError
	if !errors.As(err, &typeErr) {
		return fmt.Errorf("decode the events: %w", err)
	}

	if typeErr.Field != "" {
		// an element: the decoder of the whole request names it by its path
		return &elementTypeError{err: typeErr}
	}

	// the value of the field is not an array
	named := *typeErr
	named.Struct = "CollectEvalDataRequest"
	named.Field = "events"

	return &named
}

// elementTypeError is the error of an element of the events that is not an object, with the text that the decoder gives
// it when it decodes the whole request.
type elementTypeError struct {
	err *json.UnmarshalTypeError
}

func (e *elementTypeError) Error() string {
	return "json: cannot unmarshal " + e.err.Value + " into CollectEvalDataRequest.events." + e.err.Field +
		" of type " + e.err.Type.String()
}

func (e *elementTypeError) Unwrap() error { return e.err }

// CollectEvalDataRequest is the body of a request of the data collector, decoded with a limit on its events. Its name
// is the one of the model: the decoder puts it in the text of an error, and a client may read it.
type CollectEvalDataRequest struct {
	Meta   exporter.FeatureEventMetadata `json:"meta"`
	Events boundedEvents                 `json:"events"`
}
