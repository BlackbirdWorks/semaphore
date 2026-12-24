package semaphore_test

import (
	"bytes"
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math/rand/v2"
	"reflect"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/internal/relay/handler/semaphore"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

// The reference collector is the way events were read before they were read straight into their types: the whole
// array becomes one map per event, and a round trip through JSON makes the typed event. The fuzz target below holds
// the collector to it for any body: same answer, same events, same types of the values. It is a copy for the test
// only, nothing in production calls it.

// hostileSeedSize is the size of the bodies of the hostile shapes that seed the fuzz target.
const hostileSeedSize = 64 << 10

// keyField and defaultField are the names of two fields of an event that the generator and the filter name.
const (
	kindField              = "kind"
	trackingKind           = "tracking"
	userKeyField           = "userKey"
	keyField               = "key"
	defaultField           = "default"
	contextKindField       = "contextKind"
	creationDateField      = "creationDate"
	evaluationContextField = "evaluationContext"
)

// noCounters is the counters of a request that logs no line.
const noCounters = "invalid=0 millis=0\n"

// unknownName is a key or field name no fixture defines.
const unknownName = "unknown"

// errNotObject is the error of an event that is not an object, when the stock read has none.
var errNotObject = errors.New("event is not an object")

// CollectEvalDataRequest has the name of the request of the handler: the decoder puts it in the text of an error.
type CollectEvalDataRequest struct {
	Meta   exporter.FeatureEventMetadata `json:"meta"`
	Events Events                        `json:"events"`
}

// Events is the list of events as a slice of maps decodes it, with the text of an error that the handler
// gave it (the decoder of the whole request, as far as the handler could tell).
type Events struct {
	items []map[string]any
}

// plainValue is one JSON value read as v1 read an any: a number is a float64, a repeated member replaces the earlier
// one whatever its kind (v2 merges two objects). Each kind is read by the stock decoder; the method picks the kind.
type plainValue struct{ value any }

// publicFlagSet is a flag set that is the public one, or not, and that holds some flags.
type publicFlagSet struct {
	service.FlagSet

	flags map[string]struct{}
	// keys are the flag keys of the feature events the flag set took, trackedKinds the kinds of its tracking events
	keys         []string
	trackedKinds []string
	accepted     int
	dropped      int
	tracked      int
	public       bool
	// full is a queue that refuses the tracking events.
	full bool
}

type publicResolver struct {
	service.FlagSetResolver

	set service.FlagSet
}

// UnmarshalJSON reads the value in one pass over its tokens: a method on every level of the nesting would make the
// decoder scan the rest of the value once per level, which is the square of the depth for a deep body.
func (p *plainValue) UnmarshalJSON(data []byte) error {
	dec := jsontext.NewDecoder(bytes.NewReader(data), jsonkit.Lenient())

	var (
		value any
		err   error
	)

	// the value is an event when it is an object: the members no event field names are not read
	if dec.PeekKind() == jsontext.KindBeginObject {
		value, err = readPlainObject(dec, true)
	} else {
		value, err = readPlain(dec)
	}

	if err != nil {
		return err
	}

	p.value = value

	return nil
}

// readPlain reads the next value of the decoder as plainValue defines it. A scalar is read by the stock decoder.
func readPlain(dec *jsontext.Decoder) (any, error) {
	kind := dec.PeekKind()
	if kind == jsontext.KindBeginObject {
		return readPlainObject(dec, false)
	}

	if kind == jsontext.KindBeginArray {
		return readPlainList(dec)
	}

	raw, err := dec.ReadValue()
	if err != nil {
		return nil, fmt.Errorf("read value: %w", err)
	}

	var scalar any

	err = jsonkit.Unmarshal(raw, &scalar)
	if err != nil {
		return nil, fmt.Errorf("read value: %w", err)
	}

	return scalar, nil
}

// namesEventField says that the name is the name of a field of a feature or a tracking event, the collector matching
// names without case.
func namesEventField(name string) bool {
	events := []reflect.Type{reflect.TypeFor[exporter.FeatureEvent](), reflect.TypeFor[exporter.TrackingEvent]()}

	for _, event := range events {
		for field := range event.Fields() {
			tag, _, _ := strings.Cut(field.Tag.Get("json"), ",")
			if strings.EqualFold(tag, name) {
				return true
			}
		}
	}

	return false
}

func readPlainObject(dec *jsontext.Decoder, event bool) (any, error) {
	//nolint:errcheck // best-effort read/decode in test handler or fake
	_, _ = dec.ReadToken()

	object := map[string]any{}

	for dec.PeekKind() != jsontext.KindEndObject {
		name, err := dec.ReadToken()
		if err != nil {
			return nil, fmt.Errorf("read value: %w", err)
		}

		// the token is valid until the next read
		key := name.String()

		if event && !namesEventField(key) {
			// the member is not kept, but a number out of range of a float64 in it refuses the request
			_, err = readPlain(dec)
			if err != nil {
				return nil, err
			}

			continue
		}

		member, err := readPlain(dec)
		if err != nil {
			return nil, err
		}

		object[key] = member
	}

	//nolint:errcheck // best-effort read/decode in test handler or fake
	_, _ = dec.ReadToken()

	return object, nil
}

func readPlainList(dec *jsontext.Decoder) (any, error) {
	//nolint:errcheck // best-effort read/decode in test handler or fake
	_, _ = dec.ReadToken()

	list := []any{}

	for dec.PeekKind() != jsontext.KindEndArray {
		elem, err := readPlain(dec)
		if err != nil {
			return nil, err
		}

		list = append(list, elem)
	}

	//nolint:errcheck // best-effort read/decode in test handler or fake
	_, _ = dec.ReadToken()

	return list, nil
}

func (r *Events) UnmarshalJSON(data []byte) error {
	// a request that has the key twice calls this twice: the second events replace the first, none of the first stays
	r.items = nil

	// The replacing read decides what the events are. When it fails, or an event is not an object, the stock read gives
	// the text of the error.
	var decoded []plainValue

	err := jsonkit.Unmarshal(data, &decoded)
	if err == nil {
		r.items = nil

		if decoded != nil {
			r.items = make([]map[string]any, len(decoded))
		}

		for i, event := range decoded {
			object, isObject := event.value.(map[string]any)
			if event.value != nil && !isObject {
				err = errNotObject
			}

			r.items[i] = object
		}
	}

	if err != nil {
		var stock []map[string]any

		stockErr := jsonkit.Unmarshal(data, &stock)
		if stockErr != nil {
			err = stockErr
		}

		r.items = nil

		return referenceNamed(err)
	}

	return nil
}

func referenceNamed(err error) error {
	return err
}

// referenceCreationDate returns the date in seconds.
func referenceCreationDate(input int64) int64 {
	const maxSeconds = 9999999999

	if input > maxSeconds {
		var converted int64

		//nolint:errcheck // test helper parses controlled fixture input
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
	event map[string]any, meta exporter.FeatureEventMetadata,
) (*exporter.FeatureEvent, int, error) {
	// a null member sets nothing, and the creation date is read as a number whose fraction is cut off
	present := maps.Clone(event)
	maps.DeleteFunc(present, func(_ string, value any) bool { return value == nil })

	marshalled, err := json.Marshal(present, jsonkit.Wire())
	if err != nil {
		return nil, 0, fmt.Errorf("marshal feature event: %w", err)
	}

	var wire struct {
		exporter.FeatureEvent

		CreationDate float64 `json:"creationDate"`
	}

	err = json.Unmarshal(marshalled, &wire, jsonkit.Lenient())
	if err != nil {
		return nil, 0, fmt.Errorf("unmarshal feature event: %w", err)
	}

	featureEv := wire.FeatureEvent
	featureEv.CreationDate = int64(wire.CreationDate)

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

	// encoding/json (v1) skipped a null member of a struct; encoding/json/v2 sets the zero value, which a member of the
	// same name without case that came before would lose
	present := maps.Clone(event)
	maps.DeleteFunc(present, func(_ string, value any) bool { return value == nil })

	marshalled, err := json.Marshal(present, jsonkit.Wire())
	if err != nil {
		return nil, 0, fmt.Errorf("marshal tracking event: %w", err)
	}

	err = json.Unmarshal(marshalled, &trackingEv, jsonkit.Lenient())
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

		_, _ = out.WriteString(text)
		_, _ = counts.WriteString(counted)
	}

	return strings.ReplaceAll(out.String(), "json: unable to ", "json: cannot "), counts.String()
}

// referenceOne is the answer to a body for a flag set that tells (and is public) or not, and the counters of the line
// the request logs ("invalid=0 millis=0" when it logs none).
func referenceOne(body []byte, told bool) (string, string) {
	var request CollectEvalDataRequest

	if len(body) > 0 {
		err := json.Unmarshal(body, &request, jsonkit.Lenient())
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

	for _, event := range request.Events.items {
		if event[kindField] == trackingKind {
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

		//nolint:errcheck // optional type assertion in test fake or helper
		key, _ := event[keyField].(string)
		if told && key != publicKey {
			dropped++
			notIngested++

			continue
		}

		featured, inMillis, err := referenceFeature(event, request.Meta)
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
		_, _ = out.WriteString("  " + dumpFeatureEvent(ev) + "\n")
	}

	for _, ev := range tracking {
		_, _ = out.WriteString("  " + dumpTrackingEvent(ev) + "\n")
	}

	return out.String(), fmt.Sprintf("invalid=%d millis=%d\n", invalid, millis)
}

// referenceRefusal is the text of the answer to a body that does not decode.
func referenceRefusal(_ error) string {
	return "collectEvalData: invalid input data"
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
		"version", "source", "metadata", evaluationContextField, "trackingEventDetails", unknownName, "other",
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
// events, with the same types, whichever way the events are read. The seeds are the recorded bodies and a few hundred
// generated ones, so a plain `go test` runs them all.
func FuzzCollectEvalData_Handle(f *testing.F) {
	for _, row := range recordedCollectRows(f) {
		f.Add(row.body)
	}

	// the shapes that make a decoder work harder than its input, small enough to compare quickly
	for _, shape := range hostileShapes() {
		f.Add(shape.build(hostileSeedSize))
	}

	// members at and over the bounds of an event, which are not built
	for _, member := range []string{
		`"metadata":` + object(exporter.MaxEventMapKeys+1, "1"),
		`"metadata":{"a":{"b":{"c":1}}}`,
		`"evaluationContext":{"a":` + quoted(exporter.MaxEventStringBytes+1) + `}`,
		`"value":{"k":` + quoted(exporter.MaxClientValueBytes) + `}`,
		`"value":` + nested("[", "]", exporter.MaxClientValueDepth+1, "1"),
	} {
		f.Add([]byte(`{"events":[` + feature(member) + `]}`))
		f.Add([]byte(`{"events":[` + tracked(member) + `],"meta":{}}`))
	}

	rng := rand.New(rand.NewPCG(10, 2))
	for range 300 {
		f.Add([]byte(generatedBody(rng)))
	}

	f.Add([]byte(`{"events":[]}garbage`))
	f.Add([]byte(`{"events":[{"key":"pub"`))
	f.Add([]byte(`{"events":[{"kind":"feature","key":"pub","KEY":"private"}]}`))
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
// without case: the bodies that have such keys are held to an answer only, see [hasCaseVariants].
func assertAgreesWithReference(t *testing.T, body []byte) {
	t.Helper()

	gotText, gotCounted := describeCollect(t, body), describeCounters(t, body)
	if hasCaseVariants(body) || hasExactDuplicates(body) || hasKindOrKeySpelledOtherwise(body) {
		// which of two keys that differ only in their case wins, and what a key written twice makes (the decoder merges
		// the values), is the rule of each decoder: only that the collector answers is held
		return
	}

	text, counted := referenceAnswer(body)

	assert.Equal(t, answerClass(text)+"counters: "+counted, answerClass(gotText)+"counters: "+gotCounted)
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

func (p *publicFlagSet) CollectTrackingEventData(event *exporter.TrackingEvent) {
	p.tracked++
	p.trackedKinds = append(p.trackedKinds, event.Kind)
}

func (p *publicFlagSet) AcceptTrackingEventData(event *exporter.TrackingEvent) bool {
	if p.full {
		return false
	}

	p.tracked++
	p.trackedKinds = append(p.trackedKinds, event.Kind)

	return true
}

func (p *publicFlagSet) IsPublic() bool { return p.public }

func (p *publicFlagSet) HasFlag(key string) bool {
	_, ok := p.flags[key]

	return ok
}

func (p *publicFlagSet) DropNotPublic(count int) { p.dropped += count }

func (p *publicFlagSet) AcceptEventData(event *exporter.FeatureEvent) bool {
	p.CollectEventData(event)

	return true
}

func (p *publicFlagSet) CollectEventData(event *exporter.FeatureEvent) {
	p.accepted++
	p.keys = append(p.keys, event.Key)
}

//nolint:ireturn // implements service.FlagSetResolver
func (r publicResolver) FlagSet(string) (service.FlagSet, error) { return r.set, nil }

// The events of a caller of the public flag set are accepted for its flags only: the others are dropped and counted,
// and the answer counts only what was ingested. A flag set that a key names is held to its own flags the same way: a
// caller of one tenant cannot send events for the flags of another to the exporters they share.
func TestCollectEvalData_PublicScope(t *testing.T) {
	t.Parallel()

	event := func(key string) string {
		return `{"kind":"feature","contextKind":"user","userKey":"u","creationDate":1,"key":"` + key +
			`","variation":"v","value":true,"default":false}`
	}

	body := `{"meta":{"app":"x"},"events":[` + event(publicKey) + "," + event("private") + "," + event("nope") + `]}`

	tests := []struct {
		name         string
		public       bool
		wantIngested int
		wantAccepted int
		wantDropped  int
	}{
		{name: "the public flag set", public: true, wantIngested: 1, wantAccepted: 1, wantDropped: 2},
		{
			name:         "a flag set with a key holds its own flags only",
			public:       false,
			wantIngested: 1,
			wantAccepted: 1,
			wantDropped:  2,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			set := &publicFlagSet{flags: map[string]struct{}{publicKey: {}}, public: tt.public}
			ctrl := semaphore.NewCollectEvalData(
				publicResolver{set: set},
				&metric.Metrics{},
				semaphore.DefaultCollectorMaxEvents,
			)

			out, err := ctrl.Handle(context.Background(), &semaphore.CollectEvalDataInput{
				Request: semaphore.NewRequest("", protocol.MIMEApplicationJSON), RawBody: []byte(body),
			})
			require.NoError(t, err)

			assert.Equal(t, tt.wantIngested, out.Body.IngestedContentCount)
			assert.Equal(t, tt.wantAccepted, set.accepted)
			assert.Equal(t, tt.wantDropped, set.dropped)
		})
	}
}

// A member written twice with names that differ in case is one value for the whole element: the flag key that the
// public filter checks is the flag key that is exported, and so is its kind: the last spelling of a member wins.
func TestCollectEvalData_OneReadingOfKeyAndKind(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		event        string
		wantKeys     []string
		wantTracked  []string
		wantIngested int
		wantDropped  int
	}{
		{
			name:  "key then KEY, the last is exported and refused",
			event: `{"kind":"feature","key":"` + publicKey + `","KEY":"private"}`, wantDropped: 1,
		},
		{
			name:     "KEY then key, the last is exported and kept",
			event:    `{"kind":"feature","KEY":"private","key":"` + publicKey + `"}`,
			wantKeys: []string{publicKey}, wantIngested: 1,
		},
		{
			name:     "key then Key, both of the public flag",
			event:    `{"kind":"feature","key":"` + publicKey + `","Key":"` + publicKey + `"}`,
			wantKeys: []string{publicKey}, wantIngested: 1,
		},
		{
			name:        "kind then KIND, the last is the kind: a tracking event",
			event:       `{"kind":"feature","KIND":"tracking","key":"` + publicKey + `"}`,
			wantTracked: []string{"tracking"}, wantIngested: 1,
		},
		{
			name:     "KIND then kind, a feature that says feature is read as one kind",
			event:    `{"KIND":"tracking","kind":"feature","key":"` + publicKey + `"}`,
			wantKeys: []string{publicKey}, wantIngested: 1,
		},
		{
			name:     "kind then Kind of two features, the last is the kind",
			event:    `{"kind":"feature","Kind":"other","key":"` + publicKey + `"}`,
			wantKeys: []string{publicKey}, wantIngested: 1,
		},
		{
			name:  "tracking: kind then KIND, the last is the kind: a feature event of a private flag, refused",
			event: `{"kind":"tracking","KIND":"feature","key":"clicked","creationDate":1}`, wantDropped: 1,
		},
		{
			name:        "tracking: KIND then kind is one kind",
			event:       `{"KIND":"feature","kind":"tracking","key":"clicked","creationDate":1}`,
			wantTracked: []string{trackingKind}, wantIngested: 1,
		},
		{
			name:        "tracking: key then KEY is exported as the last",
			event:       `{"kind":"tracking","key":"a","KEY":"b","creationDate":1}`,
			wantTracked: []string{trackingKind}, wantIngested: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			set := &publicFlagSet{flags: map[string]struct{}{publicKey: {}}, public: true}
			ctrl := semaphore.NewCollectEvalData(
				publicResolver{set: set},
				&metric.Metrics{},
				semaphore.DefaultCollectorMaxEvents,
			)

			out, err := ctrl.Handle(context.Background(), &semaphore.CollectEvalDataInput{
				Request: semaphore.NewRequest("", protocol.MIMEApplicationJSON),
				RawBody: []byte(`{"events":[` + tt.event + `]}`),
			})
			require.NoError(t, err)

			assert.Equal(t, tt.wantKeys, set.keys)
			assert.Equal(t, tt.wantTracked, set.trackedKinds)
			assert.Equal(t, tt.wantIngested, out.Body.IngestedContentCount)
			assert.Equal(t, tt.wantDropped, set.dropped)
		})
	}
}

// A tracking event has no flag key to check: it reaches the exporters of the flag set of a caller with a key and of a
// caller without one (the public flag set, which works without a key). The feature events in the same batch are kept
// to the flags of the flag set.
func TestCollectEvalData_PublicScopeTrackingEvents(t *testing.T) {
	t.Parallel()

	tracking := `{"kind":"tracking","contextKind":"user","userKey":"u","creationDate":1,` +
		`"key":"clicked","evaluationContext":{"targetingKey":"u"},"trackingEventDetails":{"value":1}}`
	private := `{"kind":"feature","contextKind":"user","userKey":"u","creationDate":1,"key":"private",` +
		`"variation":"v","value":true,"default":false}`

	badTracking := `{"kind":"tracking","creationDate":"bad"}`
	badFeature := `{"kind":"feature","creationDate":"bad","key":"own"}`
	millisTracking := `{"kind":"tracking","contextKind":"user","userKey":"u","creationDate":1700000000000,` +
		`"key":"clicked","evaluationContext":{"targetingKey":"u"},"trackingEventDetails":{"value":1}}`

	tests := []struct {
		name         string
		body         string
		public       bool
		full         bool
		wantIngested int
		wantTracked  int
		wantAccepted int
		wantDropped  int
		wantLines    int
		wantInvalid  int
		wantMillis   int
	}{
		{
			name: "the public flag set keeps a tracking event by default",
			body: `{"meta":{},"events":[` + tracking + `]}`, public: true,
			wantIngested: 1, wantTracked: 1, wantAccepted: 0, wantDropped: 0,
		},
		{
			name: "a flag set with a key", body: `{"meta":{},"events":[` + tracking + `]}`, public: false,
			wantIngested: 1, wantTracked: 1, wantAccepted: 0, wantDropped: 0,
		},
		{
			name: "the public flag set, a tracking event and an event of a private flag",
			body: `{"meta":{},"events":[` + tracking + `,` + private + `]}`, public: true,
			wantIngested: 1, wantTracked: 1, wantAccepted: 0, wantDropped: 1,
		},
		{
			name: "a full queue refuses the tracking events and they are not ingested",
			body: `{"meta":{},"events":[` + tracking + `,` + tracking + `]}`, public: true, full: true,
			wantIngested: 0, wantTracked: 0, wantAccepted: 0, wantDropped: 0,
		},
		{
			name: "many invalid tracking events log one line and are not ingested",
			body: `{"meta":{},"events":[` + strings.Repeat(
				badTracking+",",
				49,
			) + badTracking + `]}`,
			public:       true,
			wantIngested: 0,
			wantTracked:  0,
			wantAccepted: 0,
			wantDropped:  0,
			wantLines:    1,
			wantInvalid:  50,
		},
		{
			name:         "invalid events of both kinds from a caller with a key log one line",
			body:         `{"meta":{},"events":[` + badTracking + `,` + badFeature + `,` + badTracking + `,` + tracking + `]}`,
			public:       false,
			wantIngested: 1,
			wantTracked:  1,
			wantAccepted: 0,
			wantDropped:  0,
			wantLines:    1,
			wantInvalid:  3,
		},
		{
			name: "creation dates in milliseconds log one line and the events are ingested",
			body: `{"meta":{},"events":[` + strings.Repeat(
				millisTracking+",",
				29,
			) + millisTracking + `]}`,
			public:       true,
			wantIngested: 30,
			wantTracked:  30,
			wantAccepted: 0,
			wantDropped:  0,
			wantLines:    1,
			wantMillis:   30,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			set := &publicFlagSet{flags: map[string]struct{}{"own": {}}, public: tt.public, full: tt.full}
			ctrl := semaphore.NewCollectEvalData(
				publicResolver{set: set},
				&metric.Metrics{},
				semaphore.DefaultCollectorMaxEvents,
			)

			logger, logs := slogutil.NewObserver(slog.LevelDebug)
			out, err := ctrl.Handle(requestContext(t, logger, "req-1"), &semaphore.CollectEvalDataInput{
				Request: semaphore.NewRequest("", protocol.MIMEApplicationJSON), RawBody: []byte(tt.body),
			})
			require.NoError(t, err)

			assert.Equal(t, tt.wantIngested, out.Body.IngestedContentCount)
			assert.Equal(t, tt.wantTracked, set.tracked)
			assert.Equal(t, tt.wantAccepted, set.accepted)
			assert.Equal(t, tt.wantDropped, set.dropped)

			require.Len(t, logs.All(), tt.wantLines)

			for _, entry := range logs.All() {
				assert.Equal(t, slog.LevelDebug, entry.Level)
				assert.Equal(t, int64(tt.wantInvalid), entry.ContextMap()["invalid"])
				assert.Equal(t, int64(tt.wantMillis), entry.ContextMap()["creationDateInMilliseconds"])
				assert.NotContains(t, entry.Message, "bad", "nothing of the events is in the line")
			}
		})
	}
}

// Capabilities states what the stub has: nothing of the flag set it wraps.
func (p *publicFlagSet) Capabilities() service.FlagSetCapabilities {
	return service.FlagSetCapabilities{Public: p, Events: p}
}

// hasCaseVariants says that an event of the body has two keys that are the same without case.
func hasCaseVariants(body []byte) bool {
	var request CollectEvalDataRequest

	if json.Unmarshal(body, &request, jsonkit.Lenient()) != nil {
		return false
	}

	for _, event := range request.Events.items {
		seen := map[string]struct{}{}

		for key := range event {
			folded := strings.ToLower(key)
			if _, dup := seen[folded]; dup {
				return true
			}

			seen[folded] = struct{}{}
		}
	}

	return false
}

// answerClass is the answer, and for a refused body only its status and error code: the wording of the decoder's path
// in the text is its own.
func answerClass(answer string) string {
	if !strings.HasPrefix(answer, "told=true: 400") {
		return answer
	}

	var out strings.Builder

	for line := range strings.Lines(answer) {
		before, _, _ := strings.Cut(line, "err=")
		_, _ = out.WriteString(before + "\n")
	}

	return out.String()
}

// hasKindOrKeySpelledOtherwise says that an event of the body names its kind or its flag key with another case than
// "kind" or "key". The reference takes the struct from the member of any case and the kind and the flag key it checks
// from the exact name, so that one element can be a feature that says it is tracking, or an event of a flag that is
// not the one the filter checked: the collector reads one value of each, the struct's, and makes a kind that
// disagrees invalid.
func hasKindOrKeySpelledOtherwise(body []byte) bool {
	var request CollectEvalDataRequest

	if json.Unmarshal(body, &request, jsonkit.Lenient()) != nil {
		return false
	}

	for _, event := range request.Events.items {
		for key := range event {
			if spelledOtherwise(key, kindField) || spelledOtherwise(key, keyField) {
				return true
			}
		}
	}

	return false
}

// spelledOtherwise says that a member name is the field name for the decoder (which ignores case, hyphens and
// underscores) but not exactly.
func spelledOtherwise(member, field string) bool {
	folded := strings.NewReplacer("-", "", "_", "").Replace(member)

	return member != field && strings.EqualFold(folded, field)
}

// hasExactDuplicates says that the body is valid JSON only when a name written twice is allowed. A malformed body
// (truncated, trailing data) is not one: it stays in the comparison.
func hasExactDuplicates(body []byte) bool {
	invalidUTF8 := jsontext.AllowInvalidUTF8(true)

	return jsontext.Value(body).IsValid(jsontext.AllowDuplicateNames(true), invalidUTF8) &&
		!jsontext.Value(body).IsValid(invalidUTF8)
}
