package semaphore

import (
	"bytes"
	"errors"
	"math"
	"slices"
	"strconv"
	"strings"
	"unicode/utf16"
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

// member is a key of a tracking event that names a field, with the span of its value. A key that is repeated keeps
// one member, the last value, as the map of the generic decoder did.
type member struct {
	// name is the decoded key.
	name  string
	value span
	// tracking is the index of the field that the key names.
	tracking int8
}

// eventScanner reads the events of one array.
type eventScanner struct {
	// variants maps a key that is not the name of the field to its member, made when the element has one.
	variants map[string]int
	lastText string
	// the names of the fields of the two kinds of event
	trackingNames [trackFields]string
	featureNames  [featFields]string
	// members are the keys of the element that name a field of a tracking event, one for each distinct key.
	members []member
	data    []byte
	// chosen are the values that name each field of a feature event, and exactFeature says that the key was the name.
	chosen [featFields]span
	// exactAt is the member of the key that is the name of each tracking field, plus one, zero for none.
	exactAt [trackFields]int
	// the last string that was decoded, so a key read twice is decoded once
	lastSpan span
	// keyBuf is the room to unescape a key, which is not zeroed again for each key
	keyBuf       [maxMatchingKey]byte
	exactFeature [featFields]bool
	// bad is set when the generic decoder would have refused the array
	bad bool
}

// initialMembers is the room for the members of an element that name a field, which no event of the providers exceeds.
const initialMembers = 16

// maxMatchingKey is the length in the request of the longest key that can name a field: at most 20 characters of at
// most 6 bytes (an escape).
const maxMatchingKey = 120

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
		s.reset()
		s.finish(event)

		return pos + len("null")
	case '{':
		return s.object(pos, event)
	default:
		s.bad = true

		return len(s.data)
	}
}

// reset empties what the previous element left. A table that grew large is dropped, not emptied, so an element
// costs nothing for the size of an earlier one.
func (s *eventScanner) reset() {
	const keepMembers = 1024

	if cap(s.members) > keepMembers {
		s.members = make([]member, 0, initialMembers)
	}

	s.members = s.members[:0]
	s.variants = nil
	s.exactAt = [trackFields]int{}
	s.exactFeature = [featFields]bool{}

	for i := range s.chosen {
		s.chosen[i] = span{-1, -1}
	}
}

// object reads the members of the object at pos, then converts them.
func (s *eventScanner) object(pos int, event *collectedEvent) int {
	s.reset()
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

		s.classify(span{keyStart, keyEnd}, span{pos, valueEnd}, &kindSpan, &keySpan)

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
// A feature event keeps the value of each field as it goes, a tracking event keeps one member for each distinct key,
// so the memory is the one of what is kept and not of what is scanned.
func (s *eventScanner) classify(key, value span, kindSpan, keySpan *span) {
	raw := s.data[key.start+1 : key.end-1]
	name := raw
	plain := isPlainKey(raw)

	if !plain {
		if len(raw) > maxMatchingKey {
			return // too long to name a field
		}

		name = appendUnquoted(s.keyBuf[:0], raw)
	}

	if string(name) == "kind" {
		*kindSpan = value
	}

	if string(name) == "key" {
		*keySpan = value
	}

	feature, exactFeature := matchName(name, plain, s.featureNames[:])
	if feature >= 0 && (exactFeature || !s.exactFeature[feature]) {
		s.chosen[feature] = value
		s.exactFeature[feature] = s.exactFeature[feature] || exactFeature
	}

	tracking, exactTracking := matchName(name, plain, s.trackingNames[:])
	if tracking >= 0 {
		s.addMember(name, value, tracking, exactTracking)
	}
}

// addMember keeps the value of the tracking field that the key names, the last one of a key that is repeated.
func (s *eventScanner) addMember(name []byte, value span, tracking int8, exact bool) {
	if exact {
		if at := s.exactAt[tracking]; at > 0 {
			s.members[at-1].value = value

			return
		}

		s.members = append(s.members, member{name: s.trackingNames[tracking], value: value, tracking: tracking})
		s.exactAt[tracking] = len(s.members)

		return
	}

	if at, ok := s.variants[string(name)]; ok {
		s.members[at].value = value

		return
	}

	if s.variants == nil {
		s.variants = map[string]int{}
	}

	text := string(name)
	s.variants[text] = len(s.members)
	s.members = append(s.members, member{name: text, value: value, tracking: tracking})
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
// says that the key has no byte over 127, so a name of another length is not it.
func matchName(key []byte, ascii bool, names []string) (int8, bool) {
	found := int8(-1)

	for i, name := range names {
		if string(key) == name {
			return int8(i), true
		}

		if found < 0 && (!ascii || len(key) == len(name)) && equalFold(key, name) {
			found = int8(i)
		}
	}

	return found, false
}

// equalFold is [strings.EqualFold] of a key and a name that is ASCII, with no allocation. The only characters over 127
// that are the same as an ASCII letter without case are the Kelvin sign (k) and the long s.
func equalFold(key []byte, name string) bool {
	pos := 0

	for i := range len(name) {
		if pos >= len(key) {
			return false
		}

		want := lower(name[i])

		if char := key[pos]; char < utf8.RuneSelf {
			if lower(char) != want {
				return false
			}

			pos++

			continue
		}

		char, size := utf8.DecodeRune(key[pos:])
		if char != kelvinSign && char != longS || char == kelvinSign && want != 'k' || char == longS && want != 's' {
			return false
		}

		pos += size
	}

	return pos == len(key)
}

const (
	kelvinSign = '\u212A'
	longS      = '\u017F'
)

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
	pos = numberText(s.data, pos)
	exponent := bytes.ContainsAny(s.data[start:pos], "eE")

	// a number without an exponent and of fewer than 300 digits is far below the largest float64
	if (exponent || pos-start > maxPlainNumberLength) && outOfRange(s.data[start:pos]) {
		s.bad = true
	}

	return pos
}

// overflowFrom is the smallest positive number that a float64 cannot hold, as the digits of an integer: halfway between
// the largest float64 and the next power of two, 2^1024 - 2^970 (a number that is exactly halfway rounds to the even
// neighbour, which is out of range). It has overflowDigits digits.
const (
	overflowFrom = "1797693134862315807937289714053034150799341327100378269361737789804449682927647509466490179775872070" +
		"9633028641669288791094655554785194040263065748867150582068190890200070838367627385484581771153176447" +
		"5730270069855571366959622842914819860834936475292719074168444365510704342711559699508093042880177904" +
		"174497792"
	overflowDigits = len(overflowFrom)
	// exponentStop is the exponent from which [strconv.ParseFloat] reads no more digits of an exponent: a larger one is
	// out of range or zero whatever follows, except when the mantissa has as many digits as that.
	exponentStop = 10_000
)

// outOfRange tells whether the number text is too large for a float64, as [strconv.ParseFloat] reports it with
// [strconv.ErrRange], and false for a text that it does not read as a number (that is another error). It reads the
// text once and copies nothing: the digits are compared with the first number that does not fit.
func outOfRange(num []byte) bool {
	pos := signLength(num)

	// the digits of the mantissa: lead zeros are skipped, the point splits the integer part from the fraction
	var (
		first     = -1 // position of the first digit that is not zero
		intDigits = 0  // digits before the point, zeros included
		digits    = 0
		leadZeros = 0
		point     = false
	)

	for ; pos < len(num); pos++ {
		char := num[pos]

		switch {
		case char >= '0' && char <= '9':
			if first < 0 && char == '0' {
				leadZeros++
			} else if first < 0 {
				first = pos
			}

			digits++

			if !point {
				intDigits++
			}
		case char == '.' && !point:
			point = true
		default:
			return outOfRangeWithExponent(num, pos, first, digits, intDigits-leadZeros)
		}
	}

	return outOfRangeWithExponent(num, pos, first, digits, intDigits-leadZeros)
}

// outOfRangeWithExponent finishes outOfRange at pos, the end of the mantissa: first is where its first digit that is
// not zero is, digits how many digits it has, and order the position of that digit before the point (negative after
// it).
func outOfRangeWithExponent(num []byte, pos, first, digits, order int) bool {
	if digits == 0 {
		return false // no digit at all is not a number
	}

	exponent := 0

	if pos < len(num) {
		if num[pos] != 'e' && num[pos] != 'E' {
			return false
		}

		var ok bool

		exponent, ok = readExponent(num[pos+1:])
		if !ok {
			return false
		}
	}

	if first < 0 {
		return false // zero
	}

	// the value is 0.DIGITS x 10^magnitude, DIGITS being the digits from the first that is not zero
	magnitude := order + exponent

	switch {
	case magnitude > overflowDigits:
		return true
	case magnitude < overflowDigits:
		return false
	}

	return digitsReach(num[first:], overflowFrom)
}

// signLength is 1 when the text starts with a sign, else 0.
func signLength(text []byte) int {
	if len(text) > 0 && (text[0] == '-' || text[0] == '+') {
		return 1
	}

	return 0
}

// decimalBase is the base of the digits of a number.
const decimalBase = 10

// readExponent reads the part of a number after its e: a sign, then digits. ok is false when there is no digit or when
// something else follows. The digits of a very large exponent are read as ParseFloat reads them: it stops at 10,000.
func readExponent(text []byte) (int, bool) {
	pos := signLength(text)
	negative := pos > 0 && text[0] == '-'

	if pos == len(text) {
		return 0, false
	}

	value := 0

	for ; pos < len(text); pos++ {
		if text[pos] < '0' || text[pos] > '9' {
			return 0, false
		}

		if value < exponentStop {
			value = value*decimalBase + int(text[pos]-'0')
		}
	}

	if negative {
		return -value, true
	}

	return value, true
}

// digitsReach tells whether the digits of a number, from its first digit that is not zero up to its exponent (the point
// is skipped), make a number that is at least threshold, when both have the same number of digits before the point.
// Only the first len(threshold) digits count: more digits can only make a number larger.
func digitsReach(mantissa []byte, threshold string) bool {
	index := 0

	for _, char := range mantissa {
		if char == 'e' || char == 'E' {
			break
		}

		if char == '.' {
			continue
		}

		if index == len(threshold) {
			return true
		}

		switch {
		case char > threshold[index]:
			return true
		case char < threshold[index]:
			return false
		}

		index++
	}

	// fewer digits than the threshold: the missing ones are zeros, which equal the threshold only when it ends there
	return index == len(threshold)
}

// numberText returns the position after the characters of the number at pos.
func numberText(data []byte, pos int) int {
	for pos < len(data) && isNumberChar(data[pos]) {
		pos++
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
		// an escape, or bytes that are not UTF-8
		text = string(appendUnquoted(make([]byte, 0, len(raw)), raw))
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
	decoded, _ := s.decode(where.start)

	return decoded
}

// decode decodes the value at pos and returns the position after it. A value is read once, whatever its nesting: an
// element hands the position after it back to its container, nothing measures a value that is decoded after. The
// depth is the one the decoder that calls it allows (the document was checked, 10,000 levels at most).
func (s *eventScanner) decode(pos int) (any, int) {
	switch s.data[pos] {
	case '"':
		end := s.stringEnd(pos)

		return s.text(span{pos, end}), end
	case 't':
		return true, pos + len("true")
	case 'f':
		return false, pos + len("false")
	case 'n':
		return nil, pos + len("null")
	case '[':
		return s.decodeArray(pos)
	case '{':
		return s.decodeObject(pos)
	default:
		end := numberText(s.data, pos)
		number, _ := strconv.ParseFloat(string(s.data[pos:end]), float64Bits)

		return number, end
	}
}

// decodeArray decodes the array at pos and returns the position after it.
func (s *eventScanner) decodeArray(pos int) ([]any, int) {
	items := []any{}
	pos = s.skipSpace(pos + 1)

	for pos < len(s.data) && s.data[pos] != ']' {
		var item any

		item, pos = s.decode(pos)
		items = append(items, item)
		pos = s.skipSpace(pos)

		if s.data[pos] == ',' {
			pos = s.skipSpace(pos + 1)
		}
	}

	return items, pos + 1
}

// decodeObject decodes the object at pos into a map and returns the position after it; a key that is repeated keeps
// its last value.
func (s *eventScanner) decodeObject(pos int) (map[string]any, int) {
	out := map[string]any{}

	return out, s.decodeObjectInto(out, pos)
}

// decodeObjectInto adds the members of the object at pos to out and returns the position after it.
func (s *eventScanner) decodeObjectInto(out map[string]any, pos int) int {
	pos = s.skipSpace(pos + 1)

	for pos < len(s.data) && s.data[pos] != '}' {
		keyEnd := s.stringEnd(pos)
		key := s.text(span{pos, keyEnd})
		pos = s.skipSpace(s.skipSpace(keyEnd) + 1)

		var item any

		item, pos = s.decode(pos)
		out[key] = item
		pos = s.skipSpace(pos)

		if s.data[pos] == ',' {
			pos = s.skipSpace(pos + 1)
		}
	}

	return pos + 1
}

// appendUnquoted appends the text of the bytes between the quotes of a JSON string, as the standard decoder reads
// it: escapes are replaced, and a byte that is not UTF-8 or a lone surrogate becomes U+FFFD.
func appendUnquoted(out, raw []byte) []byte {
	for pos := 0; pos < len(raw); {
		char := raw[pos]

		switch {
		case char == '\\':
			var consumed int

			out, consumed = appendEscape(out, raw[pos:])
			pos += consumed
		case char < utf8.RuneSelf:
			out = append(out, char)
			pos++
		default:
			decoded, size := utf8.DecodeRune(raw[pos:])
			out = utf8.AppendRune(out, decoded)
			pos += size
		}
	}

	return out
}

// appendEscape appends the character of the escape at the start of raw and returns the bytes it used.
func appendEscape(out, raw []byte) ([]byte, int) {
	const shortEscape = 2

	switch raw[1] {
	case 'b':
		return append(out, '\b'), shortEscape
	case 'f':
		return append(out, '\f'), shortEscape
	case 'n':
		return append(out, '\n'), shortEscape
	case 'r':
		return append(out, '\r'), shortEscape
	case 't':
		return append(out, '\t'), shortEscape
	case 'u':
		first := hexEscape(raw)
		if !utf16.IsSurrogate(first) {
			return utf8.AppendRune(out, first), unicodeEscape
		}

		if pair := utf16.DecodeRune(first, hexEscape(raw[unicodeEscape:])); pair != utf8.RuneError {
			return utf8.AppendRune(out, pair), surrogatePairEscape
		}

		return utf8.AppendRune(out, utf8.RuneError), unicodeEscape
	default: // the quote, the backslash and the slash stand for themselves
		return append(out, raw[1]), shortEscape
	}
}

// unicodeEscape is the length of \uXXXX, and surrogatePairEscape the length of two.
const (
	unicodeEscape       = 6
	surrogatePairEscape = 2 * unicodeEscape
	hexDigitBits        = 4
	hexLetterBase       = 10
)

// hexEscape returns the character of the \uXXXX at the start of raw, or -1 when raw does not start with one.
func hexEscape(raw []byte) rune {
	if len(raw) < unicodeEscape || raw[0] != '\\' || raw[1] != 'u' {
		return -1
	}

	var number rune

	for _, digit := range raw[2:unicodeEscape] {
		switch {
		case digit >= '0' && digit <= '9':
			number = number<<hexDigitBits + rune(digit-'0')
		case digit >= 'a' && digit <= 'f':
			number = number<<hexDigitBits + rune(digit-'a'+hexLetterBase)
		case digit >= 'A' && digit <= 'F':
			number = number<<hexDigitBits + rune(digit-'A'+hexLetterBase)
		default:
			return -1
		}
	}

	return number
}

// convertFeature builds the feature event, as mapstructure did: the value of a field is the one of the key that is
// the name of the field, or else the one that is the same without case; it must have the type of the field, null is
// no value, and a value of another type refuses the event.
func (s *eventScanner) convertFeature(event *collectedEvent) {
	chosen := &s.chosen

	var feature exporter.FeatureEvent

	if !s.featureFields(&feature, chosen) {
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

	feature.Metadata, _ = s.decodeObject(where.start)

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
	// the keys are distinct, in the order of their text as the encoder wrote a map
	slices.SortFunc(s.members, func(a, b member) int { return strings.Compare(a.name, b.name) })

	var tracking exporter.TrackingEvent

	for _, mem := range s.members {
		if !s.applyTracking(&tracking, mem) {
			return
		}
	}

	tracking.CreationDate, event.millis = formatCreationDate(tracking.CreationDate)
	event.tracking = &tracking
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
		if current == nil {
			decoded, _ := s.decodeObject(where.start)

			return decoded, true
		}

		s.decodeObjectInto(current, where.start)

		return current, true
	default:
		return current, false
	}
}
