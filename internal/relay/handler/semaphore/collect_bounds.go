package semaphore

import (
	"bytes"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"strings"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

// The bounds of an event (see [exporter.WithinClientBounds]) are applied while the request is decoded: an object or a
// list that is over them is read over, never built. In its place the event holds a small value that is over the same
// bound, so the queue refuses the event and counts it as it counts every other event over its bounds.

// valueEntryBytes is what an entry of a map or a list, and a number or a boolean, count for in the size of the value
// of an event, as [exporter.EventSize] counts them.
const valueEntryBytes = 16

// errOverBounds stops the walk of a value at the first part that is over a bound.
var errOverBounds = errors.New("over the bounds of an event")

// overBounds are the values that stand for the members over a bound, made once for a request that has any. They are
// shared by its events, which are all refused: nothing reads or changes them after that.
type overBounds struct {
	object map[string]any
	value  any
}

// collectedMeta is the "meta" member of a request, held to the bounds of the metadata of an event, which it replaces.
type collectedMeta struct {
	values exporter.FeatureEventMetadata
	over   bool
}

func (o *overBounds) objectMark() map[string]any {
	if o.object == nil {
		o.object = map[string]any{strings.Repeat("x", exporter.MaxEventStringBytes+1): nil}
	}

	return o.object
}

func (o *overBounds) valueMark() any {
	if o.value == nil {
		o.value = strings.Repeat("x", exporter.MaxClientValueBytes+1)
	}

	return o.value
}

// UnmarshalJSONFrom reads the "meta" member: null is none, and a member that is written again is merged into the
// earlier one, as the library merges into a map.
func (m *collectedMeta) UnmarshalJSONFrom(dec *jsontext.Decoder) error {
	switch byte(dec.PeekKind()) {
	case '{':
		raw, within, err := readBounded(dec, objectWithin)
		if err != nil {
			return err
		}

		if within && !m.over {
			err = jsonkit.Unmarshal(raw, &m.values)
			if err != nil {
				return decodeFailure(err)
			}
		}

		if !within || len(m.values) > exporter.MaxEventMapKeys {
			m.over = true
		}
	case 'n':
		m.over, m.values = false, nil

		return readNull(dec)
	default:
		// not an object: the decoder words the refusal
		return decodeFailure(json.UnmarshalDecode(dec, &m.values))
	}

	if m.over {
		var marks overBounds

		m.values = marks.objectMark()
	}

	return nil
}

// readBounded reads the next value as its text, which the decoder has checked, and says whether it is within bounds.
// A value that is not is not built by the caller; its numbers are still held to the range of a float64, which
// refuses the request. The text is valid until the next read of the decoder.
func readBounded(dec *jsontext.Decoder, within func(*jsontext.Decoder) error) (jsontext.Value, bool, error) {
	raw, err := dec.ReadValue()
	if err != nil {
		return nil, false, decodeFailure(err)
	}

	err = within(textDecoder(raw))

	switch {
	case err == nil:
		return raw, true, nil
	case errors.Is(err, errOverBounds):
		return nil, false, skipChecked(textDecoder(raw))
	default:
		return nil, false, decodeFailure(err)
	}
}

func textDecoder(raw jsontext.Value) *jsontext.Decoder {
	return jsontext.NewDecoder(
		bytes.NewBuffer(raw), jsontext.AllowDuplicateNames(true), jsontext.AllowInvalidUTF8(true),
	)
}

// objectWithin walks an object that becomes the metadata, the evaluation context or the tracking details of an event,
// by the rules of [exporter.WithinBounds]. A name that is written again counts again.
func objectWithin(dec *jsontext.Decoder) error {
	return boundedObject(dec, exporter.MaxEventNesting)
}

// valueWithin walks the value of a feature event, by the rules of [exporter.WithinClientBounds].
func valueWithin(dec *jsontext.Decoder) error {
	left := exporter.MaxClientValueBytes

	return sizedValue(dec, exporter.MaxClientValueDepth, &left)
}

// boundedObject walks an object whose values may hold depth levels of objects and lists.
func boundedObject(dec *jsontext.Decoder, depth int) error {
	return members(dec, func(entry, name int) error {
		if entry > exporter.MaxEventMapKeys || name > exporter.MaxEventStringBytes {
			return errOverBounds
		}

		return boundedValue(dec, depth)
	})
}

func boundedValue(dec *jsontext.Decoder, depth int) error {
	switch byte(dec.PeekKind()) {
	case '"':
		raw, err := dec.ReadValue()
		if err == nil && textLength(raw) > exporter.MaxEventStringBytes {
			return errOverBounds
		}

		return decodeFailure(err)
	case '{', '[':
		if depth <= 0 {
			return errOverBounds
		}

		return boundedObject(dec, depth-1)
	default:
		_, err := dec.ReadToken()

		return decodeFailure(err)
	}
}

// sizedValue walks a value and takes its size from left.
func sizedValue(dec *jsontext.Decoder, depth int, left *int) error {
	var err error

	switch byte(dec.PeekKind()) {
	case '"':
		var raw jsontext.Value

		raw, err = dec.ReadValue()
		if err == nil {
			*left -= textLength(raw)
		}
	case '{', '[':
		if depth <= 0 {
			return errOverBounds
		}

		err = members(dec, func(_, name int) error {
			*left -= valueEntryBytes + name

			return sizedValue(dec, depth-1, left)
		})
	default:
		_, err = dec.ReadToken()
		*left -= valueEntryBytes
	}

	if err == nil && *left < 0 {
		return errOverBounds
	}

	return decodeFailure(err)
}

// members reads an object or a list and calls each for every entry, with its number from 1 and, in an object, the
// length of its name (zero in a list). each reads the value of the entry.
func members(dec *jsontext.Decoder, each func(entry, name int) error) error {
	open, err := dec.ReadToken()
	if err != nil {
		return decodeFailure(err)
	}

	object := open.Kind() == '{'
	closing := jsontext.Kind(']')

	if object {
		closing = '}'
	}

	for entry := 1; dec.PeekKind() != closing; entry++ {
		name := 0

		if object {
			var raw jsontext.Value

			raw, err = dec.ReadValue()
			if err != nil {
				return decodeFailure(err)
			}

			name = textLength(raw)
		}

		err = each(entry, name)
		if err != nil {
			return decodeFailure(err)
		}
	}

	_, err = dec.ReadToken()

	return decodeFailure(err)
}

// textLength is the length of the string that the quoted text stands for. A text of up to the longest string of an
// event is taken at its own length, so that nothing is built for it. That is less than the string only for bytes that
// are not UTF-8, and the queue, which measures what was built, refuses such a string when it is over its bound.
func textLength(raw jsontext.Value) int {
	length := len(raw) - len(`""`)
	if length <= exporter.MaxEventStringBytes {
		return length
	}

	out, err := jsontext.AppendUnquote(nil, raw)
	if err != nil {
		return length
	}

	return len(out)
}
