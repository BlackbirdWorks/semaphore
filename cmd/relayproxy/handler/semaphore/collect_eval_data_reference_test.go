package semaphore_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/go-viper/mapstructure/v2"
	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/helper"
	"github.com/blackbirdworks/semaphore/exporter"
)

// The reference collector is the way events were read before they were read straight into their types: the whole
// array becomes one map per event, and mapstructure (feature events) or a round trip through JSON (tracking events)
// makes the typed event. The fuzz target below holds the collector to it for any body: same answer, same events,
// same types of the values. It is a copy for the test only, nothing in production calls it.

// hostileSeedSize is the size of the bodies of the hostile shapes that seed the fuzz target.
const hostileSeedSize = 128 << 10

// keyField and defaultField are the names of two fields of an event that the generator and the filter name.
const (
	kindField              = "kind"
	userKeyField           = "userKey"
	keyField               = "key"
	defaultField           = "default"
	contextKindField       = "contextKind"
	creationDateField      = "creationDate"
	evaluationContextField = "evaluationContext"
)

// CollectEvalDataRequest has the name of the request of the handler: the decoder puts it in the text of an error.
type CollectEvalDataRequest struct {
	Meta   exporter.FeatureEventMetadata `json:"meta"`
	Events referenceEvents               `json:"events"`
}

// referenceEvents is the list of events as a slice of maps decodes it, with the text of an error that the handler
// gave it (the decoder of the whole request, as far as the handler could tell). raws holds the text of each event: a
// map has no order of its keys, and the reference needs the one of the text, see [referenceResolved].
type referenceEvents struct {
	items []map[string]any
	raws  []json.RawMessage
}

func (r *referenceEvents) UnmarshalJSON(data []byte) error {
	// a request that has the key twice calls this twice: the second events replace the first, none of the first stays
	r.items, r.raws = nil, nil

	err := json.Unmarshal(data, &r.items)
	if err != nil {
		return referenceNamed(err)
	}

	err = json.Unmarshal(data, &r.raws)
	if err != nil {
		return referenceNamed(err)
	}

	return nil
}

// keyOrder is the keys of an object in the order of the text, a key that is written twice at the place of its last
// write; nil for a value that is not an object.
func keyOrder(raw json.RawMessage) []string {
	dec := json.NewDecoder(bytes.NewReader(raw))

	first, err := dec.Token()
	if delim, ok := first.(json.Delim); err != nil || !ok || delim != '{' {
		return nil
	}

	last := map[string]int{}

	for pos := 0; dec.More(); pos++ {
		token, tokenErr := dec.Token()

		name, ok := token.(string)
		if tokenErr != nil || !ok {
			return nil
		}

		var skipped json.RawMessage

		if dec.Decode(&skipped) != nil {
			return nil
		}

		last[name] = pos
	}

	keys := slices.SortedFunc(maps.Keys(last), func(a, b string) int { return last[a] - last[b] })

	return keys
}

// referenceFeatureFields are the names of the fields of a feature event that the decoder matches a key to: exactly
// first, and without case after that.
func referenceFeatureFields() []string {
	return []string{
		"Kind", "ContextKind", "UserKey", "CreationDate", "Key", "Variation", "Value", "Default", "Version", "Source",
		"Metadata",
	}
}

// referenceResolved is the event as mapstructure must see it to be deterministic. For a field that no key names
// exactly, mapstructure takes the first of the keys that are the field without case in the order of its map, which is
// random: the reference sees only the one that is written last in the text, as the collector takes it, and the rest of
// those keys are left out. A key that names a field exactly, and the keys that no field matches, stay as they are.
func referenceResolved(event map[string]any, raw json.RawMessage) map[string]any {
	resolved := maps.Clone(event)

	var order []string

	for _, field := range referenceFeatureFields() {
		if _, exact := event[field]; exact {
			continue
		}

		var candidates []string

		for key := range event {
			if strings.EqualFold(key, field) {
				candidates = append(candidates, key)
			}
		}

		if len(candidates) < 2 {
			continue
		}

		if order == nil {
			order = keyOrder(raw)
		}

		// the one that is written last stays
		slices.SortFunc(candidates, func(a, b string) int {
			return slices.Index(order, a) - slices.Index(order, b)
		})

		for _, key := range candidates[:len(candidates)-1] {
			delete(resolved, key)
		}
	}

	return resolved
}

func referenceNamed(err error) error {
	var typeErr *json.UnmarshalTypeError
	if !errors.As(err, &typeErr) {
		return fmt.Errorf("decode the events: %w", err)
	}

	if typeErr.Field != "" {
		return &referenceElementError{err: typeErr}
	}

	named := *typeErr
	named.Struct = "CollectEvalDataRequest"
	named.Field = "events"

	return &named
}

type referenceElementError struct{ err *json.UnmarshalTypeError }

func (e *referenceElementError) Error() string {
	return "json: cannot unmarshal " + e.err.Value + " into CollectEvalDataRequest.events." + e.err.Field +
		" of type " + e.err.Type.String()
}

func (e *referenceElementError) Unwrap() error { return e.err }

// referenceCreationDate returns the date in seconds.
func referenceCreationDate(input int64) int64 {
	const maxSeconds = 9999999999

	if input > maxSeconds {
		var converted int64

		_, _ = fmt.Sscan(strconv.FormatInt(input, 10)[:10], &converted)

		return converted
	}

	return input
}

// referenceMillis is 1 when the creation date is in milliseconds, which the request counts.
func referenceMillis(input int64) int {
	const maxSeconds = 9999999999

	return boolInt(input > maxSeconds)
}

// referenceFeature converts an event, and says whether its creation date was in milliseconds.
func referenceFeature(
	event map[string]any, raw json.RawMessage, meta exporter.FeatureEventMetadata,
) (*exporter.FeatureEvent, int, error) {
	var featureEv exporter.FeatureEvent

	err := mapstructure.Decode(referenceResolved(event, raw), &featureEv)
	if err != nil {
		return nil, 0, fmt.Errorf("decode feature event: %w", err)
	}

	if featureEv.Source == "" {
		featureEv.Source = "PROVIDER_CACHE"
	}

	if meta != nil {
		featureEv.Metadata = meta
	}

	millis := referenceMillis(featureEv.CreationDate)
	featureEv.CreationDate = referenceCreationDate(featureEv.CreationDate)

	return &featureEv, millis, nil
}

func referenceTracking(event map[string]any) (*exporter.TrackingEvent, int, error) {
	var trackingEv exporter.TrackingEvent

	marshalled, err := json.Marshal(event)
	if err != nil {
		return nil, 0, fmt.Errorf("marshal tracking event: %w", err)
	}

	err = json.Unmarshal(marshalled, &trackingEv)
	if err != nil {
		return nil, 0, fmt.Errorf("unmarshal tracking event: %w", err)
	}

	millis := referenceMillis(trackingEv.CreationDate)
	trackingEv.CreationDate = referenceCreationDate(trackingEv.CreationDate)

	return &trackingEv, millis, nil
}

// referenceCollect is describeCollect for the reference collector.
func referenceCollect(body []byte) string {
	text, _ := referenceAnswer(body)

	return text
}

// referenceAnswer is describeCollect and describeCounters for the reference collector, for a body: the answer and the
// events, and the counts of the events that were not converted and of the creation dates in milliseconds.
func referenceAnswer(body []byte) (string, string) {
	var out, counts strings.Builder

	for _, told := range []bool{true, false} {
		fmt.Fprintf(&out, "told=%t: ", told)
		fmt.Fprintf(&counts, "told=%t: ", told)

		text, counted := referenceOne(body, told)

		out.WriteString(text)
		counts.WriteString(counted)
	}

	return out.String(), counts.String()
}

// referenceOne is the answer to a body for a flag set that tells (and is public) or not, and the counters of the line
// the request logs ("invalid=0 millis=0" when it logs none).
func referenceOne(body []byte, told bool) (string, string) {
	var request CollectEvalDataRequest

	if len(body) > 0 {
		err := json.Unmarshal(body, &request)
		if err != nil {
			return fmt.Sprintf("%d %q\n", 400, referenceRefusal(err)), noCounters
		}
	}

	if request.Events.items == nil {
		return fmt.Sprintf("%d %q\n", 400, "collectEvalData: invalid input data"), noCounters
	}

	var features []*exporter.FeatureEvent

	var tracking []*exporter.TrackingEvent

	notIngested, dropped, invalid, millis := 0, 0, 0, 0

	for idx, event := range request.Events.items {
		if event[kindField] == "tracking" {
			tracked, inMillis, err := referenceTracking(event)

			switch {
			case err != nil:
				notIngested += boolInt(told)
				invalid++
			default:
				tracking = append(tracking, tracked)
				millis += inMillis
			}

			continue
		}

		key, _ := event[keyField].(string)
		if told && key != publicKey {
			dropped++
			notIngested++

			continue
		}

		featured, inMillis, err := referenceFeature(event, request.Events.raws[idx], request.Meta)
		if err != nil {
			notIngested += boolInt(told)
			invalid++

			continue
		}

		features = append(features, featured)
		millis += inMillis
	}

	var out strings.Builder

	fmt.Fprintf(&out, "ingested=%d dropped=%d\n", len(request.Events.items)-notIngested, dropped)

	for _, ev := range features {
		out.WriteString("  " + dumpFeatureEvent(ev) + "\n")
	}

	for _, ev := range tracking {
		out.WriteString("  " + dumpTrackingEvent(ev) + "\n")
	}

	return out.String(), fmt.Sprintf("invalid=%d millis=%d\n", invalid, millis)
}

// noCounters is the counters of a request that logs no line.
const noCounters = "invalid=0 millis=0\n"

// referenceIngest reads and converts the events of the body the way the reference does, without writing them down: the
// cost of the old reading, for the rows that compare what a body costs.
func referenceIngest(body []byte) {
	var request CollectEvalDataRequest

	err := helper.DecodeJSON(body, &request)
	if err != nil {
		// the answer of the old reading to a body that does not decode holds the text of the error, which it made as
		// the handler still does
		_ = fmt.Errorf("binding the evaluation data: %w", helper.NewHTTPError(
			http.StatusBadRequest, fmt.Sprintf("collectEvalData: invalid input data %v", err)))

		return
	}

	for idx, event := range request.Events.items {
		if event[kindField] == "tracking" {
			_, _, err = referenceTracking(event)
		} else {
			_, _, err = referenceFeature(event, request.Events.raws[idx], request.Meta)
		}

		if err != nil {
			continue
		}
	}
}

// referenceRefusal is the text of the answer to a body that does not decode.
func referenceRefusal(err error) string {
	return "collectEvalData: invalid input data code=400, message=Bad Request, err=" +
		strings.ReplaceAll(err.Error(), "semaphore_test.", "semaphore.")
}

func boolInt(b bool) int {
	if b {
		return 1
	}

	return 0
}

// generatedEvent builds the JSON of an event from a seed: each field once, in a spelling of its name, with a value
// that is right for it, wrong for it, or odd. Each field is written once, so the keys of one event are
// not the same without case: the bodies that do that are the case variant rows.
func generatedEvent(rng *rand.Rand) string {
	kinds := []string{`"feature"`, `"tracking"`, `"feature"`, `"other"`, `5`, `null`}
	fields := []string{
		kindField, contextKindField, userKeyField, creationDateField, keyField, "variation", "value", defaultField,
		"version", "source", "metadata", evaluationContextField, "trackingEventDetails", "unknown", "other",
	}
	values := []string{
		`"u"`, `""`, `"éé\n"`, `5`, `1680246000011`, `1680246000`, `1.5`, `-3`, `1e3`, `1e21`, `true`, `false`, `null`,
		`[]`, `[1,"a",null,{"b":2.5}]`, `{}`, `{"a":1,"b":null,"c":[true]}`, `"pub"`, `"123"`, `9007199254740993`,
		`1.5e9`, `12345678901234567890`, `0.1`, `-0`,
	}

	var members []string

	for _, field := range fields {
		if rng.IntN(3) == 0 {
			continue
		}

		name := field

		switch rng.IntN(5) {
		case 0:
			name = strings.ToUpper(field)
		case 1:
			name = strings.ToUpper(field[:1]) + field[1:]
		}

		value := values[rng.IntN(len(values))]
		if field == "kind" {
			value = kinds[rng.IntN(len(kinds))]
		}

		if field == keyField && rng.IntN(2) == 0 {
			value = `"` + publicKey + `"`
		}

		members = append(members, fmt.Sprintf("%q:%s", name, value))
	}

	rng.Shuffle(len(members), func(i, j int) { members[i], members[j] = members[j], members[i] })

	return "{" + strings.Join(members, ",") + "}"
}

// generatedBody is a request of a few generated events, with a meta of its own now and then.
func generatedBody(rng *rand.Rand) string {
	count := rng.IntN(5)
	events := make([]string, count)

	for i := range events {
		events[i] = generatedEvent(rng)
	}

	meta := []string{``, `"meta":{},`, `"meta":{"a":1},`, `"meta":null,`}[rng.IntN(4)]

	return `{` + meta + `"events":[` + strings.Join(events, ",") + `]}`
}

// FuzzCollectEvalData_Handle holds the collector to the reference: any body gets the same answer and the same
// events, with the same types, whichever way the events are read. The seeds are the recorded bodies and a few thousand
// generated ones, so a plain `go test` runs them all.
func FuzzCollectEvalData_Handle(f *testing.F) {
	for _, row := range recordedCollectRows(f) {
		f.Add(row.body)
	}

	// the shapes that make a decoder work harder than its input, small enough to compare quickly
	for _, shape := range hostileShapes() {
		f.Add(shape.build(hostileSeedSize))
	}

	rng := rand.New(rand.NewPCG(10, 2))
	for range 3000 {
		f.Add([]byte(generatedBody(rng)))
	}

	f.Add(caseVariantBody(64))
	f.Add(caseVariantRefusedBody(64))
	f.Add(caseVariantCountedBody(64))
	f.Add([]byte(`{"events":[{"key":"pub","vAlue":1,"VaLue":2}],"events":[{"key":"pub"}]}`))

	f.Fuzz(func(t *testing.T, body []byte) {
		assertAgreesWithReference(t, body)
	})
}

// caseVariantBody is a body of count events whose keys differ only in case: the reference takes one of the two values
// of each event at random, so the set of answers for the whole body is of 2 to the power of count.
func caseVariantBody(count int) []byte {
	events := make([]string, count)
	for i := range events {
		events[i] = `{"key":"pub","vAlue":1,"VaLue":2}`
	}

	return []byte(`{"events":[` + strings.Join(events, ",") + `]}`)
}

// caseVariantRefusedBody is caseVariantBody with one more event that the reference takes or refuses, by the one of two
// keys it picks.
func caseVariantRefusedBody(count int) []byte {
	return []byte(`{"events":[` + strings.Repeat(`{"key":"pub","vAlue":1,"VaLue":2},`, count) +
		`{"key":"pub","uSeRkEy":"u","UsErKeY":[]}]}`)
}

// caseVariantCountedBody is a body of count events whose creation dates are spelled two ways that are the same without
// case, a date of seconds and a date of milliseconds: the reference counts the "millis=" of an event by the one it
// picks, so its counter differs from run to run.
func caseVariantCountedBody(count int) []byte {
	events := make([]string, count)
	for i := range events {
		events[i] = `{"key":"pub","cReationDate":1680246000,"CreationDatE":1680246000011}`
	}

	return []byte(`{"events":[` + strings.Join(events, ",") + `]}`)
}

// assertAgreesWithReference holds the collector to the reference for a body: the status, the text of an error, the
// counters, the events and their values, compared exactly. The reference is deterministic for keys that are the same
// without case, see [referenceResolved].
func assertAgreesWithReference(t *testing.T, body []byte) {
	t.Helper()

	gotText, gotCounted := describeCollect(t, body), describeCounters(t, body)
	text, counted := referenceAnswer(body)

	assert.Equal(t, text+"counters: "+counted, gotText+"counters: "+gotCounted)
}

// TestCollectEvalData_CaseVariantKeys holds the collector to the reference for bodies whose events have keys that are
// the same without case: the reference takes one of them at random, so each event is held to the values it gave.
func TestCollectEvalData_CaseVariantKeys(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		body []byte
	}{
		{name: "one event", body: caseVariantBody(1)},
		{name: "64 events", body: caseVariantBody(64)},
		{
			name: "a field of each event and a plain one",
			body: []byte(`{"events":[{"key":"pub","vAlue":1,"VaLue":2,"variation":"a"},{"key":"pub","value":3}]}`),
		},
		{
			name: "64 events and one that the reference takes or refuses by the key it picks",
			body: caseVariantRefusedBody(64),
		},
		{name: "64 events with a date of seconds or of milliseconds", body: caseVariantCountedBody(64)},
		{
			name: "two kinds of one event",
			body: []byte(`{"events":[{"kind":"tracking","Kind":"feature","key":"pub"}]}`),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assertAgreesWithReference(t, tt.body)
		})
	}
}
