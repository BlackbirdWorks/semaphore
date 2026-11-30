package semaphore

import (
	"bytes"
	"encoding/json"
	"errors"
	"maps"
	"math"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/blackbirdworks/semaphore/exporter"
)

// The events of a request are read straight from the bytes of the array into the events the exporters receive, with no
// map and no reflection per field. The result is what the generic decoder gave (a map per event, then the typed event
// from the map), including what it accepted, what it refused and which of two keys that differ only in their case it
// took. The array has been checked to be valid JSON by the decoder that calls it, so the scanner reads structure and
// never has to reject syntax.

// errEventsUndecodable is the error of an array that the scanner refused and the generic decoder did not.
var errEventsUndecodable = errors.New("decode the events: an element is not an event")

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

// Indexes of the fields of a feature event, in the order of the struct.
const (
	featKind = iota
	featContextKind
	featUserKey
	featCreationDate
	featKey
	featVariation
	featValue
	featDefault
	featVersion
	featSource
	featMetadata
	featFields
)

// Indexes of the fields of a tracking event, in the order of the struct.
const (
	trackKind = iota
	trackContextKind
	trackUserKey
	trackCreationDate
	trackKey
	trackEvaluationContext
	trackDetails
	trackFields
)

// featureFieldNames are the names of the fields of a feature event, which the generic decoder matched exactly first and
// without case after that. trackingFieldNames are the JSON names of the tracking event.
func featureFieldNames() [featFields]string {
	return [featFields]string{
		"Kind", "ContextKind", "UserKey", "CreationDate", "Key", "Variation", "Value", "Default", "Version", "Source",
		"Metadata",
	}
}

func trackingFieldNames() [trackFields]string {
	return [trackFields]string{
		"kind", "contextKind", "userKey", "creationDate", "key", "evaluationContext", "trackingEventDetails",
	}
}

// span is the part [start, end) of the array.
type span struct{ start, end int }

// member is one key of an element that names a field of an event, with the span of its value.
type member struct {
	// key is the decoded key when it is not plain ASCII, empty otherwise (the key is then data[key.start:key.end]).
	decodedKey string
	key, value span
	// feature and tracking are the indexes of the field that the key names for each kind of event, -1 for none.
	feature, tracking int8
	// exactFeature and exactTracking say that the key is the name of the field, not only the same without case.
	exactFeature, exactTracking bool
}

// eventScanner reads the events of one array.
type eventScanner struct {
	// the names of the fields of the two kinds of event
	featureNames  [featFields]string
	trackingNames [trackFields]string
	lastText      string
	data          []byte
	members       []member
	// the last string that was decoded, so a key read twice is decoded once
	lastSpan span
	// bad is set when the generic decoder would have refused the array
	bad bool
}

// initialMembers is the room for the members of an element that name a field, which no event of the providers exceeds.
const initialMembers = 16

// scanEvents decodes the array into events. It returns false when the generic decoder would have refused the array.
func scanEvents(data []byte, capacity int) ([]collectedEvent, bool) {
	scanner := &eventScanner{
		data: data, members: make([]member, 0, initialMembers), lastSpan: span{-1, -1},
		featureNames: featureFieldNames(), trackingNames: trackingFieldNames(),
	}
	events := make([]collectedEvent, 0, capacity)

	pos := scanner.skipSpace(bytes.IndexByte(data, '[') + 1)

	for pos < len(data) && data[pos] != ']' {
		var event collectedEvent

		pos = scanner.event(pos, &event)
		if scanner.bad {
			return nil, false
		}

		events = append(events, event)
		pos = scanner.skipSpace(pos)

		if pos < len(data) && data[pos] == ',' {
			pos = scanner.skipSpace(pos + 1)
		}
	}

	return events, true
}

// skipSpace returns the position of the first byte at or after pos that is not white space.
func (s *eventScanner) skipSpace(pos int) int {
	for pos < len(s.data) {
		switch s.data[pos] {
		case ' ', '\t', '\r', '\n':
			pos++
		default:
			return pos
		}
	}

	return pos
}

// event reads the element at pos into event and returns the position after it. An element that is not an object or
// null is refused, as the generic decoder refused it.
func (s *eventScanner) event(pos int, event *collectedEvent) int {
	switch s.data[pos] {
	case 'n':
		// null is an event without a field: the generic decoder made it a nil map
		s.members = s.members[:0]
		s.finish(event)

		return pos + len("null")
	case '{':
		return s.object(pos, event)
	default:
		s.bad = true

		return len(s.data)
	}
}

// object reads the members of the object at pos, then converts them.
func (s *eventScanner) object(pos int, event *collectedEvent) int {
	s.members = s.members[:0]
	pos = s.skipSpace(pos + 1)

	var kindSpan, keySpan span

	kindSpan, keySpan = span{-1, -1}, span{-1, -1}

	for pos < len(s.data) && s.data[pos] != '}' {
		keyStart := pos
		keyEnd := s.stringEnd(pos)
		pos = s.skipSpace(keyEnd) // the colon follows
		pos = s.skipSpace(pos + 1)

		valueEnd := s.valueEnd(pos)
		if s.bad {
			return len(s.data)
		}

		key := span{keyStart, keyEnd}
		value := span{pos, valueEnd}
		s.classify(key, value, &kindSpan, &keySpan)

		pos = s.skipSpace(valueEnd)
		if s.data[pos] == ',' {
			pos = s.skipSpace(pos + 1)
		}
	}

	event.isTracking = s.isString(kindSpan, "tracking")

	if keySpan.start >= 0 && s.data[keySpan.start] == '"' {
		event.flagKey = s.text(keySpan)
	}

	s.finish(event)

	return pos + 1
}

// classify records the member: whether its key is the key "kind" or "key" of the element, and which fields it names.
func (s *eventScanner) classify(key, value span, kindSpan, keySpan *span) {
	raw := s.data[key.start+1 : key.end-1]
	plain := isPlainKey(raw)
	name := raw
	decoded := ""

	if !plain {
		decoded = s.text(key)
		name = []byte(decoded)
	}

	if string(name) == "kind" {
		*kindSpan = value
	}

	if string(name) == "key" {
		*keySpan = value
	}

	feature, exactFeature := matchName(name, plain, s.featureNames[:])
	tracking, exactTracking := matchName(name, plain, s.trackingNames[:])

	if feature < 0 && tracking < 0 {
		return
	}

	s.members = append(s.members, member{
		decodedKey: decoded, key: key, value: value,
		feature: feature, tracking: tracking, exactFeature: exactFeature, exactTracking: exactTracking,
	})
}

// isPlainKey says that the bytes between the quotes of a key are the key itself: ASCII with no escape.
func isPlainKey(raw []byte) bool {
	for _, char := range raw {
		if char == '\\' || char >= utf8.RuneSelf {
			return false
		}
	}

	return true
}

// matchName returns the index of the name that key is, or is without case, and whether it is the name itself. ascii
// says that the key has no byte over 127.
func matchName(key []byte, ascii bool, names []string) (int8, bool) {
	found := int8(-1)

	for i, name := range names {
		if string(key) == name {
			return int8(i), true
		}

		if found < 0 && equalFold(key, ascii, name) {
			found = int8(i)
		}
	}

	return found, false
}

// equalFold is [strings.EqualFold] of a key and a name, with no allocation for an ASCII key.
func equalFold(key []byte, ascii bool, name string) bool {
	if !ascii {
		return strings.EqualFold(string(key), name)
	}

	if len(key) != len(name) {
		return false
	}

	for i, char := range key {
		other := name[i]
		if char != other && lower(char) != lower(other) {
			return false
		}
	}

	return true
}

func lower(char byte) byte {
	if char >= 'A' && char <= 'Z' {
		return char + 'a' - 'A'
	}

	return char
}

// finish converts the members of the element into its event.
func (s *eventScanner) finish(event *collectedEvent) {
	if event.isTracking {
		s.convertTracking(event)

		return
	}

	s.convertFeature(event)
}

// stringEnd returns the position after the string that starts at pos.
func (s *eventScanner) stringEnd(pos int) int {
	for pos++; pos < len(s.data); pos++ {
		switch s.data[pos] {
		case '\\':
			pos++
		case '"':
			return pos + 1
		}
	}

	return len(s.data)
}

// valueEnd returns the position after the value that starts at pos, and sets bad when a number of it is out of the
// range of a float64, which the generic decoder refused.
func (s *eventScanner) valueEnd(pos int) int {
	switch s.data[pos] {
	case '"':
		return s.stringEnd(pos)
	case '[', '{':
		return s.containerEnd(pos)
	case 't', 'n':
		return pos + len("true")
	case 'f':
		return pos + len("false")
	default:
		return s.numberEnd(pos)
	}
}

// containerEnd returns the position after the array or object that starts at pos.
func (s *eventScanner) containerEnd(pos int) int {
	depth := 0

	for pos < len(s.data) {
		switch s.data[pos] {
		case '"':
			pos = s.stringEnd(pos)

			continue
		case '[', '{':
			depth++
		case ']', '}':
			depth--
		case '-', '0', '1', '2', '3', '4', '5', '6', '7', '8', '9':
			pos = s.numberEnd(pos)

			continue
		}

		pos++

		if depth == 0 {
			return pos
		}
	}

	return pos
}

// numberEnd returns the position after the number at pos, and sets bad when it is out of range.
func (s *eventScanner) numberEnd(pos int) int {
	start := pos
	exponent := false

	for ; pos < len(s.data); pos++ {
		char := s.data[pos]
		if char == 'e' || char == 'E' {
			exponent = true
		}

		if !isNumberChar(char) {
			break
		}
	}

	// a number without an exponent and of fewer than 300 digits is far below the largest float64
	if exponent || pos-start > maxPlainNumberLength {
		_, err := strconv.ParseFloat(string(s.data[start:pos]), float64Bits)
		if err != nil && isRange(err) {
			s.bad = true
		}
	}

	return pos
}

// maxPlainNumberLength is the length of the longest number, without an exponent, that is always in the range of a
// float64.
const maxPlainNumberLength = 300

const (
	// float64Bits is the size of the numbers of JSON.
	float64Bits = 64
	// exponentFormatFrom is the size from which the standard encoder writes a float64 with an exponent.
	exponentFormatFrom = 1e21
)

func isNumberChar(char byte) bool {
	return char >= '0' && char <= '9' || char == '-' || char == '+' || char == '.' || char == 'e' || char == 'E'
}

func isRange(err error) bool {
	return errors.Is(err, strconv.ErrRange)
}

// isString says that the value is the string text.
func (s *eventScanner) isString(value span, text string) bool {
	if value.start < 0 || s.data[value.start] != '"' {
		return false
	}

	raw := s.data[value.start+1 : value.end-1]
	if string(raw) == text {
		return true
	}

	if isPlainKey(raw) {
		return false
	}

	return s.text(value) == text
}

// text returns the string at the span (with its quotes), decoded as the JSON decoder decodes it.
func (s *eventScanner) text(where span) string {
	if where == s.lastSpan {
		return s.lastText
	}

	raw := s.data[where.start+1 : where.end-1]

	var text string

	switch {
	case isPlainKey(raw):
		text = internText(raw)
	case !bytes.ContainsRune(raw, '\\') && utf8.Valid(raw):
		text = string(raw)
	default:
		// an escape, or bytes that are not UTF-8: the decoder of the standard library gives the text
		_ = json.Unmarshal(s.data[where.start:where.end], &text)
	}

	s.lastSpan, s.lastText = where, text

	return text
}

// internText returns the string of the bytes, without allocating for the few values every event has.
func internText(raw []byte) string {
	switch string(raw) {
	case "feature":
		return "feature"
	case "tracking":
		return "tracking"
	case "user":
		return "user"
	case "anonymousUser":
		return "anonymousUser"
	case "SERVER":
		return "SERVER"
	case sourceProviderCache:
		return sourceProviderCache
	default:
		return string(raw)
	}
}

// value decodes the JSON value at the span into the types of the standard decoder: float64, string, bool, nil, a slice
// of values and a map of them.
func (s *eventScanner) value(where span) any {
	switch char := s.data[where.start]; char {
	case '"':
		return s.text(where)
	case 't':
		return true
	case 'f':
		return false
	case 'n':
		return nil
	case '[':
		return s.decodeArray(where)
	case '{':
		return s.decodeObject(where)
	default:
		number, _ := strconv.ParseFloat(string(s.data[where.start:where.end]), float64Bits)

		return number
	}
}

// decodeArray decodes the array at the span.
func (s *eventScanner) decodeArray(where span) []any {
	items := []any{}
	pos := s.skipSpace(where.start + 1)

	for pos < where.end && s.data[pos] != ']' {
		end := s.valueEnd(pos)
		items = append(items, s.value(span{pos, end}))
		pos = s.skipSpace(end)

		if s.data[pos] == ',' {
			pos = s.skipSpace(pos + 1)
		}
	}

	return items
}

// decodeObject decodes the object at the span into a map; a key that is repeated keeps its last value.
func (s *eventScanner) decodeObject(where span) map[string]any {
	out := map[string]any{}
	pos := s.skipSpace(where.start + 1)

	for pos < where.end && s.data[pos] != '}' {
		keyEnd := s.stringEnd(pos)
		key := s.text(span{pos, keyEnd})
		pos = s.skipSpace(s.skipSpace(keyEnd) + 1)
		end := s.valueEnd(pos)
		out[key] = s.value(span{pos, end})
		pos = s.skipSpace(end)

		if s.data[pos] == ',' {
			pos = s.skipSpace(pos + 1)
		}
	}

	return out
}

// convertFeature builds the feature event, as mapstructure did: the value of a field is the one of the key that is
// the name of the field, or else the one that is the same without case; it must have the type of the field, null is
// no value, and a value of another type refuses the event.
func (s *eventScanner) convertFeature(event *collectedEvent) {
	var chosen [featFields]span

	var exact [featFields]bool

	for i := range chosen {
		chosen[i] = span{-1, -1}
	}

	for _, mem := range s.members {
		if mem.feature < 0 {
			continue
		}

		idx := mem.feature
		if mem.exactFeature || !exact[idx] {
			chosen[idx] = mem.value
			exact[idx] = exact[idx] || mem.exactFeature
		}
	}

	var feature exporter.FeatureEvent

	if !s.featureFields(&feature, &chosen) {
		return
	}

	if feature.Source == "" {
		feature.Source = sourceProviderCache
	}

	feature.CreationDate, event.millis = formatCreationDate(feature.CreationDate)
	event.feature = &feature
}

// featureFields sets the fields of the feature event from the values, and reports whether every one had its type.
func (s *eventScanner) featureFields(feature *exporter.FeatureEvent, chosen *[featFields]span) bool {
	ok := s.setString(&feature.Kind, chosen[featKind]) &&
		s.setString(&feature.ContextKind, chosen[featContextKind]) &&
		s.setString(&feature.UserKey, chosen[featUserKey]) &&
		s.setString(&feature.Key, chosen[featKey]) &&
		s.setString(&feature.Variation, chosen[featVariation]) &&
		s.setString(&feature.Version, chosen[featVersion]) &&
		s.setString(&feature.Source, chosen[featSource])
	if !ok {
		return false
	}

	if where := chosen[featValue]; where.start >= 0 {
		feature.Value = s.value(where)
	}

	return s.featureCreationDate(feature, chosen[featCreationDate]) &&
		s.featureDefault(feature, chosen[featDefault]) &&
		s.featureMetadata(feature, chosen[featMetadata])
}

// featureCreationDate sets the date from a number, as the generic decoder did: the fraction of a number is cut off.
func (s *eventScanner) featureCreationDate(feature *exporter.FeatureEvent, where span) bool {
	if where.start < 0 || s.isNull(where) {
		return true
	}

	if !isNumber(s.data[where.start]) {
		return false
	}

	feature.CreationDate = truncatedInt(s.number(where))

	return true
}

// featureDefault sets the flag from true or false.
func (s *eventScanner) featureDefault(feature *exporter.FeatureEvent, where span) bool {
	if where.start < 0 || s.isNull(where) {
		return true
	}

	if s.data[where.start] != 't' && s.data[where.start] != 'f' {
		return false
	}

	feature.Default = s.data[where.start] == 't'

	return true
}

// featureMetadata sets the metadata from an object.
func (s *eventScanner) featureMetadata(feature *exporter.FeatureEvent, where span) bool {
	if where.start < 0 || s.isNull(where) {
		return true
	}

	if s.data[where.start] != '{' {
		return false
	}

	feature.Metadata = s.decodeObject(where)

	return true
}

// truncatedInt converts a float64 to an int64 as a Go conversion does.
func truncatedInt(number float64) int64 {
	return int64(number)
}

func isNumber(char byte) bool {
	return char == '-' || char >= '0' && char <= '9'
}

func (s *eventScanner) isNull(where span) bool {
	return s.data[where.start] == 'n'
}

// number returns the float64 of the number at the span.
func (s *eventScanner) number(where span) float64 {
	number, _ := strconv.ParseFloat(string(s.data[where.start:where.end]), float64Bits)

	return number
}

// setString sets out to the string at the span; no value and null leave it, a value that is not a string is refused.
func (s *eventScanner) setString(out *string, where span) bool {
	if where.start < 0 || s.isNull(where) {
		return true
	}

	if s.data[where.start] != '"' {
		return false
	}

	*out = s.text(where)

	return true
}

// convertTracking builds the tracking event as the standard decoder did when it read the JSON of the map of the
// event: the members are applied in the order of their keys, a key that is the same without case as a name is that
// field, and a value of another type refuses the event.
func (s *eventScanner) convertTracking(event *collectedEvent) {
	applied := s.sortedMembers()

	var tracking exporter.TrackingEvent

	for _, mem := range applied {
		if mem.tracking < 0 {
			continue
		}

		if !s.applyTracking(&tracking, mem) {
			return
		}
	}

	tracking.CreationDate, event.millis = formatCreationDate(tracking.CreationDate)
	event.tracking = &tracking
}

// sortedMembers returns the members in the order of their decoded keys, with the last of two equal keys only.
func (s *eventScanner) sortedMembers() []member {
	members := s.members

	for i := 1; i < len(members); i++ {
		for j := i; j > 0 && s.keyText(members[j]) < s.keyText(members[j-1]); j-- {
			members[j], members[j-1] = members[j-1], members[j]
		}
	}

	out := members[:0]

	for i, mem := range members {
		if i+1 < len(members) && s.keyText(members[i+1]) == s.keyText(mem) {
			continue
		}

		out = append(out, mem)
	}

	return out
}

func (s *eventScanner) keyText(mem member) string {
	if mem.decodedKey != "" {
		return mem.decodedKey
	}

	return string(s.data[mem.key.start+1 : mem.key.end-1])
}

// applyTracking sets the field that the member names and reports whether its value has the type of the field.
func (s *eventScanner) applyTracking(tracking *exporter.TrackingEvent, mem member) bool {
	switch mem.tracking {
	case trackKind:
		return s.setString(&tracking.Kind, mem.value)
	case trackContextKind:
		return s.setString(&tracking.ContextKind, mem.value)
	case trackUserKey:
		return s.setString(&tracking.UserKey, mem.value)
	case trackKey:
		return s.setString(&tracking.Key, mem.value)
	case trackCreationDate:
		return s.setCreationDate(&tracking.CreationDate, mem.value)
	case trackEvaluationContext:
		var ok bool

		tracking.EvaluationContext, ok = s.mergeMap(tracking.EvaluationContext, mem.value)

		return ok
	default:
		var ok bool

		tracking.TrackingDetails, ok = s.mergeMap(tracking.TrackingDetails, mem.value)

		return ok
	}
}

// setCreationDate sets the date from a number that is a whole number once it was written the way the standard encoder
// writes a float64, null leaves it.
func (s *eventScanner) setCreationDate(out *int64, where span) bool {
	if s.isNull(where) {
		return true
	}

	if !isNumber(s.data[where.start]) {
		return false
	}

	literal := s.data[where.start:where.end]
	if len(literal) <= maxExactDigits && isDigits(literal) {
		parsed, err := strconv.ParseInt(string(literal), 10, 64)
		if err != nil {
			return false
		}

		*out = parsed

		return true
	}

	number := s.number(where)
	if math.IsInf(number, 0) {
		return false
	}

	var buf [32]byte

	text := strconv.AppendFloat(buf[:0], number, 'f', -1, float64Bits)
	if math.Abs(number) >= exponentFormatFrom {
		text = strconv.AppendFloat(buf[:0], number, 'e', -1, float64Bits)
	}

	parsed, err := strconv.ParseInt(string(text), 10, 64)
	if err != nil {
		return false
	}

	*out = parsed

	return true
}

// maxExactDigits is the number of digits up to which an integer is a float64 without a rounding.
const maxExactDigits = 15

func isDigits(literal []byte) bool {
	if len(literal) > 0 && literal[0] == '-' {
		literal = literal[1:]
	}

	if len(literal) == 0 {
		return false
	}

	for _, char := range literal {
		if char < '0' || char > '9' {
			return false
		}
	}

	return true
}

// mergeMap returns the map once the object is added to the members it has already, and false when the value is not an
// object; null empties the map.
func (s *eventScanner) mergeMap(current map[string]any, where span) (map[string]any, bool) {
	switch s.data[where.start] {
	case 'n':
		return nil, true
	case '{':
		decoded := s.decodeObject(where)
		if current == nil {
			return decoded, true
		}

		maps.Copy(current, decoded)

		return current, true
	default:
		return current, false
	}
}
