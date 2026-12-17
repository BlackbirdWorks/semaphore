package semaphore

import (
	"bytes"
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"strconv"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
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

// Events is the list of events of a request. It reads the array one element at a time and stops at the first element
// past the limit: a body of millions of tiny events never becomes millions of events, and nothing of an array that is
// over the limit is kept.
type Events struct {
	items []collectedEvent
	// present says that the request had an array of events, empty or not.
	present bool
	limit   int
}

// collectedEvent is one element of the events of a request, as the collector hands it to the flag set.
type collectedEvent struct {
	// feature is the feature event, nil for a tracking event and for an element that could not be converted.
	feature *exporter.FeatureEvent
	// tracking is the tracking event, nil for a feature event and for an element that could not be converted.
	tracking *exporter.TrackingEvent
	// flagKey is the value of the key "key" when it is a string, the flag the public flag set checks.
	flagKey string
	// millis is 1 when the creation date was in milliseconds.
	millis int
	// isTracking says that the element has the kind "tracking": it is a tracking event, or one that failed to convert.
	isTracking bool
}

// sourceProviderCache is the source of an event that has none.
const sourceProviderCache = "PROVIDER_CACHE"

// featureWire is a feature event as it is sent: the creation date is read as a number whose fraction is cut off.
type featureWire struct {
	exporter.FeatureEvent

	CreationDate float64 `json:"creationDate"`
}

// trackingWire is a tracking event as it is sent.
type trackingWire struct {
	exporter.TrackingEvent

	CreationDate float64 `json:"creationDate"`
}

// errEventsNotArray is the error of an events value that is neither null nor an array, when the decoder has none.
var errEventsNotArray = errors.New("events must be an array")

// notArray returns the error the decoder gives for a value that is read as a list of objects.
func notArray(data []byte) error {
	var list []map[string]any

	err := jsonv2.Unmarshal(data, &list, jsonkit.Lenient())
	if err != nil {
		return fmt.Errorf("%w", err)
	}

	return errEventsNotArray
}

// UnmarshalJSON decodes a JSON array of objects, and refuses an array of more than the limit. The array has been
// checked to be valid JSON by the decoder that calls it.
func (b *Events) UnmarshalJSON(data []byte) error {
	b.items, b.present = nil, false

	dec := jsontext.NewDecoder(bytes.NewReader(data), jsonkit.Lenient())

	kind := dec.PeekKind()
	if kind == 'n' {
		return nil
	}

	if kind != '[' {
		return notArray(data)
	}

	// the elements are counted before any is decoded: an array over the limit costs a pass over its tokens only
	count, err := countEvents(data, b.limit)
	if err != nil {
		return err
	}

	_, err = dec.ReadToken()
	if err != nil {
		return fmt.Errorf("read events: %w", err)
	}

	items := make([]collectedEvent, 0, count)

	for dec.PeekKind() != ']' {
		raw, readErr := dec.ReadValue()
		if readErr != nil {
			return fmt.Errorf("read event: %w", readErr)
		}

		event, eventErr := decodeEvent(raw)
		if eventErr != nil {
			return fmt.Errorf("event %d: %w", len(items), eventErr)
		}

		items = append(items, event)
	}

	b.items, b.present = items, true

	return nil
}

// countEvents returns the number of elements of the array, and refuses one of more than limit: it stops at the first
// element past the limit.
func countEvents(data []byte, limit int) (int, error) {
	dec := jsontext.NewDecoder(bytes.NewReader(data), jsonkit.Lenient())

	_, err := dec.ReadToken()
	if err != nil {
		return 0, fmt.Errorf("read events: %w", err)
	}

	count := 0

	for dec.PeekKind() != ']' {
		if count >= limit {
			return 0, &tooManyEventsError{limit: limit}
		}

		err = dec.SkipValue()
		if err != nil {
			return 0, fmt.Errorf("read event: %w", err)
		}

		count++
	}

	return count, nil
}

// decodeEvent reads one element. The members are read first without their values being read: that refuses an element
// that is not an object, and gives the kind and the flag key (the last of a key that is written twice). A number out of
// range anywhere in the element refuses the request, as the decoder of GO Feature Flag does. A field of the wrong type
// makes the event invalid (no feature, no tracking), which the handler counts.
func decodeEvent(raw jsontext.Value) (collectedEvent, error) {
	var (
		event   collectedEvent
		members map[string]jsontext.Value
	)

	err := jsonv2.Unmarshal(raw, &members, jsontext.AllowDuplicateNames(true), jsontext.AllowInvalidUTF8(true))
	if err != nil {
		return event, fmt.Errorf("%w", err)
	}

	err = checkNumbers(raw)
	if err != nil {
		return event, err
	}

	var kind string

	_ = jsonv2.Unmarshal(members["kind"], &kind)
	_ = jsonv2.Unmarshal(members["key"], &event.flagKey)
	event.isTracking = kind == "tracking"

	if event.isTracking {
		var wire trackingWire

		if jsonv2.Unmarshal(raw, &wire, jsonkit.Lenient()) == nil {
			tracking := wire.TrackingEvent
			if date, ok := wholeDate(wire.CreationDate); ok {
				tracking.CreationDate, event.millis = formatCreationDate(date)
				event.tracking = &tracking
			}
		}

		return event, nil
	}

	var wire featureWire

	if jsonv2.Unmarshal(raw, &wire, jsonkit.Lenient()) == nil {
		feature := wire.FeatureEvent
		if feature.Source == "" {
			feature.Source = sourceProviderCache
		}

		feature.CreationDate, event.millis = formatCreationDate(int64(wire.CreationDate))
		event.feature = &feature
	}

	return event, nil
}

// maxWholeDate is 2^63, the first float64 that is no int64.
const maxWholeDate = 1 << 63

// checkNumbers refuses a value that has a number a float64 cannot hold.
func checkNumbers(raw jsontext.Value) error {
	dec := jsontext.NewDecoder(bytes.NewReader(raw), jsonkit.Lenient())

	for {
		token, err := dec.ReadToken()
		if errors.Is(err, io.EOF) {
			return nil
		}

		if err != nil {
			return fmt.Errorf("read event: %w", err)
		}

		if token.Kind() != '0' {
			continue
		}

		_, parseErr := strconv.ParseFloat(token.String(), 64)
		if errors.Is(parseErr, strconv.ErrRange) {
			return fmt.Errorf("a number is out of range of a float64: %w", strconv.ErrRange)
		}
	}
}

// wholeDate converts a creation date of a tracking event, which must be a whole number.
func wholeDate(number float64) (int64, bool) {
	if number <= -maxWholeDate || number >= maxWholeDate {
		return 0, false
	}

	date := int64(number)

	return date, float64(date) == number
}

// CollectEvalDataRequest is the body of a request of the data collector, decoded with a limit on its events. Its name
// is the one of the model: the decoder puts it in the text of an error, and a client may read it.
type CollectEvalDataRequest struct {
	Meta   exporter.FeatureEventMetadata `json:"meta"`
	Events Events                        `json:"events"`
}
