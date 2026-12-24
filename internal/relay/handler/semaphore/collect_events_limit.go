package semaphore

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/blackbirdworks/semaphore/exporter"
)

// DefaultCollectorMaxEvents is the default largest number of events in one request of the data collector. An official
// provider flushes at 10000 pending events and keeps at most twice that after a failed flush: no official client
// sends more.
const DefaultCollectorMaxEvents = 20000

// sourceProviderCache is the source of an event that has none.
const sourceProviderCache = "PROVIDER_CACHE"

// minEvents is the number of events the list of a request has room for at first.
const minEvents = 64

// The bits of the members in wrong, and the members of each kind of event.
const (
	bitKind uint32 = 1 << iota
	bitContextKind
	bitUserKey
	bitKey
	bitCreationDate
	bitVariation
	bitVersion
	bitSource
	bitDefault
	bitMetadata
	bitEvaluationContext
	bitTrackingDetails

	wrongCommon  = bitKind | bitContextKind | bitUserKey | bitKey | bitCreationDate
	wrongFeature = bitVariation | bitVersion | bitSource | bitDefault | bitMetadata
	wrongTracked = bitEvaluationContext | bitTrackingDetails
)

// kindTracking is the kind of a tracking event.
const kindTracking = "tracking"

// maxWholeDate is 2^63, the first float64 that is no int64.
const maxWholeDate = 1 << 63

// errEventsNotArray is the error of an events value that is neither null nor an array, when the decoder has none.
var errEventsNotArray = errors.New("events must be an array")

// errNumberRange is the refusal of a number out of range of a float64.
var errNumberRange = fmt.Errorf("a number is out of range of a float64: %w", strconv.ErrRange)

// tooManyEventsError is the error of a request that holds more events than the limit.
type tooManyEventsError struct {
	limit int
}

// Events is the list of events of a request. It reads the array one element at a time and stops at the first element
// past the limit: a body of millions of tiny events never becomes millions of events, and nothing of an array that is
// over the limit is kept.
type Events struct {
	items []collectedEvent
	// present says that the request had an array of events, empty or not.
	present bool
	limit   int
	// bounds stays when the member is written again, as what it holds is made once for a request.
	bounds boundState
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

// decodeError is the error of a body the decoder cannot read. Its text is the one of the library: v2 passes the syntax
// error of the decoder on as it is, and words the others with the Go type and the path of the value, so the text a
// client reads does not change. It unwraps to the error of the decoder.
type decodeError struct {
	cause error
}

// eventObject is the Go type that names an element which is not an object, in the message of the decoder.
type eventObject struct{}

// eventFields holds the members of one element, whatever its kind: the members of a feature event and of a tracking
// event do not share a name with a different meaning, so one set of fields reads both. A member is matched by its
// name as the library matches the name of a field (the exact name first, then without case, dashes and underscores);
// a name that is written again, in any spelling, is read again and the last one wins, for the key and the kind as for
// any other member, but a member of the wrong type makes the event invalid whatever comes after it. The event that is
// built from these fields is the only place the flag key is taken from.
type eventFields struct {
	metadata, evaluationContext, tracking map[string]any
	value                                 any
	// bounds is what applying the bounds keeps; it is one for the whole request.
	bounds                          *boundState
	kind, contextKind, userKey, key string
	variation, version, source      string
	creationDate                    float64
	isDefault                       bool
	// wrong has a bit for each member whose last value is of the wrong type.
	wrong uint32
}

// CollectEvalDataRequest is the body of a request of the data collector, decoded with a limit on its events. Its name
// is the one of the model: the decoder puts it in the text of an error, and a client may read it.
type CollectEvalDataRequest struct {
	Meta   collectedMeta `json:"meta"`
	Events Events        `json:"events"`
}

func (e *tooManyEventsError) Error() string {
	return fmt.Sprintf("too many events in the request: the limit is %d", e.limit)
}

// UnmarshalJSONFrom reads a JSON array of objects straight from the stream of the request body, and refuses an array
// of more than the limit.
func (b *Events) UnmarshalJSONFrom(dec *jsontext.Decoder) error {
	b.items, b.present = nil, false

	kind := dec.PeekKind()
	if kind == 'n' {
		_, err := dec.ReadToken()
		if err != nil {
			return decodeFailure(err)
		}

		return nil
	}

	if kind != '[' {
		var list []eventObject

		err := json.UnmarshalDecode(dec, &list)
		if err != nil {
			return decodeFailure(err)
		}

		return errEventsNotArray
	}

	_, err := dec.ReadToken()
	if err != nil {
		return decodeFailure(err)
	}

	var (
		items  []collectedEvent
		fields = eventFields{bounds: &b.bounds}
	)

	for dec.PeekKind() != ']' {
		// the limit is checked before the element is read: an array over the limit stops at its first element past it,
		// and nothing of it is kept
		if len(items) >= b.limit {
			return &tooManyEventsError{limit: b.limit}
		}

		event, eventErr := readEvent(dec, &fields)
		if eventErr != nil {
			// a fault of the text is the decoder's own, with its place; a refusal of the element names the element
			if _, syntax := errors.AsType[*jsontext.SyntacticError](eventErr); syntax {
				return decodeFailure(eventErr)
			}

			// the cause is wrapped: the decode error of the element is not the one of the whole body
			return fmt.Errorf("event %d: %w", len(items), decodeCause(eventErr))
		}

		// the list doubles: the count is not known before the array is read, and append grows a long list by a fourth
		if len(items) == cap(items) {
			items = slices.Grow(items, max(len(items), minEvents))
		}

		items = append(items, event)
	}

	// the closing bracket
	_, err = dec.ReadToken()
	if err != nil {
		return decodeFailure(err)
	}

	b.items, b.present = items, true

	return nil
}

func (e *decodeError) Error() string { return e.cause.Error() }

func (e *decodeError) Unwrap() error { return e.cause }

// decodeCause returns the error of the decoder inside a decode error, and err itself otherwise.
func decodeCause(err error) error {
	if failure, ok := errors.AsType[*decodeError](err); ok {
		return failure.cause
	}

	return err
}

// decodeFailure returns the decode error of err, or nil when err is nil. The end of a walk at a bound is no fault of
// the text and stays as it is.
func decodeFailure(err error) error {
	if err == nil || errors.Is(err, errOverBounds) {
		return err
	}

	return &decodeError{cause: err}
}

// readEvent reads one element from the stream. The decoder does all the lexing, the checking of the text and the
// decoding of strings; a member of the wrong type makes the event invalid (no feature, no tracking), which the handler
// counts, and the rest of the element is still read. An element that is not an object refuses the request, and so does
// a number out of range of a float64, as the decoder of GO Feature Flag does.
func readEvent(dec *jsontext.Decoder, fields *eventFields) (collectedEvent, error) {
	var event collectedEvent

	kind := dec.PeekKind()

	if kind == 'n' {
		// null is the empty element, as the library reads null into a struct
		_, err := dec.ReadToken()
		if err != nil {
			return event, decodeFailure(err)
		}

		*fields = eventFields{bounds: fields.bounds}

		return fields.build(), nil
	}

	if kind != '{' {
		var none eventObject

		err := json.UnmarshalDecode(dec, &none)
		if err != nil {
			return event, decodeFailure(err)
		}

		return event, nil
	}

	// the fields are one value for the whole request: each element starts from the empty ones
	*fields = eventFields{bounds: fields.bounds}

	_, err := dec.ReadToken()
	if err != nil {
		return event, decodeFailure(err)
	}

	for dec.PeekKind() != '}' {
		name, nameErr := dec.ReadToken()
		if nameErr != nil {
			return event, decodeFailure(nameErr)
		}

		err = fields.readMember(dec, name.String())
		if err != nil {
			return event, err
		}
	}

	_, err = dec.ReadToken()
	if err != nil {
		return event, decodeFailure(err)
	}

	return fields.build(), nil
}

// readMember reads the value of the member with the given name.
func (f *eventFields) readMember(dec *jsontext.Decoder, name string) error {
	handled, err := f.readCommon(dec, name)
	if !handled {
		handled, err = f.readFeature(dec, name)
	}

	if !handled {
		handled, err = f.readTracking(dec, name)
	}

	if handled {
		return err
	}

	// a name of another case, or with dashes or underscores, is the member it spells, as the library matches the names
	// of a struct; a name that no member has is skipped
	known := foldedMember(name)
	if known != "" {
		return f.readMember(dec, known)
	}

	return skipChecked(dec)
}

// readCommon reads a member that both kinds of event have, and says whether the name is one.
func (f *eventFields) readCommon(dec *jsontext.Decoder, name string) (bool, error) {
	switch name {
	case "kind":
		return true, readKnown(dec, &f.kind, &f.wrong, bitKind)
	case "contextKind":
		return true, readKnown(dec, &f.contextKind, &f.wrong, bitContextKind)
	case "userKey":
		return true, readString(dec, &f.userKey, &f.wrong, bitUserKey)
	case "key":
		return true, readString(dec, &f.key, &f.wrong, bitKey)
	case "creationDate":
		return true, readNumber(dec, &f.creationDate, &f.wrong, bitCreationDate)
	default:
		return false, nil
	}
}

// readFeature reads a member of a feature event, and says whether the name is one.
func (f *eventFields) readFeature(dec *jsontext.Decoder, name string) (bool, error) {
	var err error

	switch name {
	case "variation":
		err = readString(dec, &f.variation, &f.wrong, bitVariation)
	case "version":
		err = readString(dec, &f.version, &f.wrong, bitVersion)
	case "source":
		err = readKnown(dec, &f.source, &f.wrong, bitSource)
	case "default":
		err = readBool(dec, &f.isDefault, &f.wrong, bitDefault)
	case "metadata":
		f.metadata, err = f.readMap(dec, bitMetadata)
	case "value":
		f.value, err = f.readValue(dec)
	default:
		return false, nil
	}

	return true, err
}

// readTracking reads a member of a tracking event, and says whether the name is one.
func (f *eventFields) readTracking(dec *jsontext.Decoder, name string) (bool, error) {
	var err error

	switch name {
	case "evaluationContext":
		f.evaluationContext, err = f.readMap(dec, bitEvaluationContext)
	case "trackingEventDetails":
		f.tracking, err = f.readMap(dec, bitTrackingDetails)
	default:
		return false, nil
	}

	return true, err
}

// memberNames are the names of the members that an element reads.
func memberNames() []string {
	return []string{
		"kind",
		"contextKind",
		"userKey",
		"key",
		"creationDate",
		"variation",
		"version",
		"source",
		"default",
		"metadata",
		"value",
		"evaluationContext",
		"trackingEventDetails",
	}
}

// foldedMember returns the member that the name spells when case, dashes and underscores are left out, the matching
// of names of encoding/json/v2 with MatchCaseInsensitiveNames, or "" when it spells none. The name was already tried
// as it is.
func foldedMember(name string) string {
	folded := strings.Map(func(r rune) rune {
		if r == '_' || r == '-' {
			return -1
		}

		return r
	}, name)

	for _, member := range memberNames() {
		if member != name && strings.EqualFold(folded, member) {
			return member
		}
	}

	return ""
}

// build makes the event of the fields. The kind of the fields tells which event it is, and the flag key of a valid
// event is the key of the fields, the one that is exported.
func (f *eventFields) build() collectedEvent {
	event := collectedEvent{flagKey: f.key, isTracking: f.kind == kindTracking}

	if f.wrong&wrongCommon != 0 {
		return event
	}

	if event.isTracking {
		if f.wrong&wrongTracked != 0 {
			return event
		}

		date, ok := wholeDate(f.creationDate)
		if !ok {
			return event
		}

		seconds, millis := formatCreationDate(date)
		event.millis = millis
		event.tracking = &exporter.TrackingEvent{
			Kind: f.kind, ContextKind: f.contextKind, UserKey: f.userKey, CreationDate: seconds, Key: f.key,
			EvaluationContext: f.evaluationContext, TrackingDetails: f.tracking,
		}

		return event
	}

	if f.wrong&wrongFeature != 0 {
		return event
	}

	source := f.source
	if source == "" {
		source = sourceProviderCache
	}

	seconds, millis := formatCreationDate(int64(f.creationDate))
	event.millis = millis
	event.feature = &exporter.FeatureEvent{
		Kind: f.kind, ContextKind: f.contextKind, UserKey: f.userKey, CreationDate: seconds, Key: f.key,
		Variation: f.variation, Value: f.value, Default: f.isDefault, Version: f.version, Source: source,
		Metadata: f.metadata,
	}

	return event
}

// readString reads a string member; null is the empty string, and any other kind marks the group as wrong.
func readString(dec *jsontext.Decoder, dst *string, wrong *uint32, bit uint32) error {
	kind := dec.PeekKind()

	if kind == '"' {
		token, err := dec.ReadToken()
		if err != nil {
			return decodeFailure(err)
		}

		*wrong &^= bit
		*dst = token.String()

		return nil
	}

	return readOther(dec, kind, wrong, bit, func() { *dst = "" })
}

// readOther reads a value that is not the kind a member takes: null resets the member, any other kind marks the group
// of the member as wrong.
func readOther(dec *jsontext.Decoder, kind jsontext.Kind, wrong *uint32, bit uint32, reset func()) error {
	if kind == 'n' {
		*wrong &^= bit

		reset()

		return readNull(dec)
	}

	*wrong |= bit

	return skipChecked(dec)
}

// readKnown is [readString] for a member that has a few values in every request ("kind", "contextKind" and "source"):
// the text of a value that is one of them is the constant, not a new string for each event.
func readKnown(dec *jsontext.Decoder, dst *string, wrong *uint32, bit uint32) error {
	if dec.PeekKind() != '"' {
		return readString(dec, dst, wrong, bit)
	}

	token, err := dec.ReadToken()
	if err != nil {
		return decodeFailure(err)
	}

	*wrong &^= bit

	switch token.String() {
	case "feature":
		*dst = "feature"
	case kindTracking:
		*dst = kindTracking
	case "user":
		*dst = "user"
	case "anonymousUser":
		*dst = "anonymousUser"
	case "SERVER":
		*dst = "SERVER"
	case sourceProviderCache:
		*dst = sourceProviderCache
	default:
		*dst = token.String()
	}

	return nil
}

// readBool reads a bool member; null is false.
func readBool(dec *jsontext.Decoder, dst *bool, wrong *uint32, bit uint32) error {
	kind := dec.PeekKind()

	if kind == 't' || kind == 'f' {
		token, err := dec.ReadToken()
		if err != nil {
			return decodeFailure(err)
		}

		*wrong &^= bit
		*dst = token.Bool()

		return nil
	}

	return readOther(dec, kind, wrong, bit, func() { *dst = false })
}

// readNumber reads a number member; null is zero. A number out of range of a float64 refuses the request.
func readNumber(dec *jsontext.Decoder, dst *float64, wrong *uint32, bit uint32) error {
	kind := dec.PeekKind()

	if kind == '0' {
		token, err := dec.ReadToken()
		if err != nil {
			return decodeFailure(err)
		}

		number, err := token.Float()
		if err != nil {
			return errNumberRange
		}

		*wrong &^= bit
		*dst = number

		return nil
	}

	return readOther(dec, kind, wrong, bit, func() { *dst = 0 })
}

// readMap reads an object member into a map; null is no map. A repeated member replaces the earlier one. An object
// over the bounds of an event is not built.
func (f *eventFields) readMap(dec *jsontext.Decoder, bit uint32) (map[string]any, error) {
	kind := dec.PeekKind()

	if kind != '{' {
		return nil, readOther(dec, kind, &f.wrong, bit, func() {})
	}

	raw, within, err := f.bounds.readBounded(dec, objectWithin)
	if err != nil {
		return nil, err
	}

	f.wrong &^= bit

	if !within {
		return f.bounds.objectMark(), nil
	}

	var object map[string]any

	err = f.bounds.decode(raw, &object)
	if err != nil {
		return nil, err
	}

	return object, nil
}

// readNull reads a null.
func readNull(dec *jsontext.Decoder) error {
	_, err := dec.ReadToken()
	if err != nil {
		return decodeFailure(err)
	}

	return nil
}

// skipChecked reads over a value that no field takes: a member of the wrong type, or one that no field names. A number
// out of range of a float64 in it still refuses the request, as the decoder of GO Feature Flag does: it is looked for
// with the tokens, which only a member that is not read into a field pays for.
func skipChecked(dec *jsontext.Decoder) error {
	depth := 0

	for {
		token, err := dec.ReadToken()
		if err != nil {
			return decodeFailure(err)
		}

		kind := token.Kind()

		if kind == '{' || kind == '[' {
			depth++
		}

		if kind == '}' || kind == ']' {
			depth--
		}

		if kind == '0' {
			_, err = token.Float()
			if err != nil {
				return errNumberRange
			}
		}

		if depth == 0 {
			return nil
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

// readValue reads the value of a feature event. A string, a boolean and null are read as tokens; a number goes
// through the default decoding, whose rules for it are not repeated here, and so does an object or a list that is
// within the bounds of a value; one that is not is not built.
func (f *eventFields) readValue(dec *jsontext.Decoder) (any, error) {
	switch byte(dec.PeekKind()) {
	case '"':
		token, err := dec.ReadToken()
		if err != nil {
			return nil, decodeFailure(err)
		}

		return token.String(), nil
	case 't', 'f':
		token, err := dec.ReadToken()
		if err != nil {
			return nil, decodeFailure(err)
		}

		return token.Bool(), nil
	case 'n':
		_, err := dec.ReadToken()

		return nil, decodeFailure(err)
	case '{', '[':
		raw, within, err := f.bounds.readBounded(dec, valueWithin)
		if err != nil || !within {
			return f.bounds.valueMark(), err
		}

		var value any

		err = f.bounds.decode(raw, &value)

		return value, err
	}

	var value any

	err := json.UnmarshalDecode(dec, &value)

	return value, decodeFailure(err)
}
