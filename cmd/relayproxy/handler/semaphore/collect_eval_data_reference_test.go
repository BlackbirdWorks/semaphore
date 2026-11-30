package semaphore_test

import (
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"strconv"
	"strings"
	"testing"

	"github.com/go-viper/mapstructure/v2"
	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/exporter"
)

// The reference collector is the way events were read before they were read straight into their types: the whole
// array becomes one map per event, and mapstructure (feature events) or a round trip through JSON (tracking events)
// makes the typed event. The fuzz target below holds the collector to it for any body: same answer, same events,
// same types of the values. It is a copy for the test only, nothing in production calls it.

// referenceRepeats is how many times the reference runs again on a body that differs, to find out whether it agrees
// with itself: one of two keys that are the same without case is taken at random, so a body can need many runs to
// show it.
const referenceRepeats = 40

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
// gave it (the decoder of the whole request, as far as the handler could tell).
type referenceEvents struct{ items []map[string]any }

func (r *referenceEvents) UnmarshalJSON(data []byte) error {
	err := json.Unmarshal(data, &r.items)
	if err != nil {
		return referenceNamed(err)
	}

	return nil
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

func referenceFeature(event map[string]any, meta exporter.FeatureEventMetadata) (*exporter.FeatureEvent, error) {
	var featureEv exporter.FeatureEvent

	err := mapstructure.Decode(event, &featureEv)
	if err != nil {
		return nil, fmt.Errorf("decode feature event: %w", err)
	}

	if featureEv.Source == "" {
		featureEv.Source = "PROVIDER_CACHE"
	}

	if meta != nil {
		featureEv.Metadata = meta
	}

	featureEv.CreationDate = referenceCreationDate(featureEv.CreationDate)

	return &featureEv, nil
}

func referenceTracking(event map[string]any) (*exporter.TrackingEvent, error) {
	var trackingEv exporter.TrackingEvent

	marshalled, err := json.Marshal(event)
	if err != nil {
		return nil, fmt.Errorf("marshal tracking event: %w", err)
	}

	err = json.Unmarshal(marshalled, &trackingEv)
	if err != nil {
		return nil, fmt.Errorf("unmarshal tracking event: %w", err)
	}

	trackingEv.CreationDate = referenceCreationDate(trackingEv.CreationDate)

	return &trackingEv, nil
}

// referenceCollect is describeCollect for the reference collector.
func referenceCollect(body []byte) string {
	var out strings.Builder

	for _, told := range []bool{true, false} {
		fmt.Fprintf(&out, "told=%t: ", told)

		out.WriteString(referenceOne(body, told))
	}

	return out.String()
}

func referenceOne(body []byte, told bool) string {
	var request CollectEvalDataRequest

	if len(body) > 0 {
		err := json.Unmarshal(body, &request)
		if err != nil {
			return fmt.Sprintf("%d %q\n", 400,
				"collectEvalData: invalid input data code=400, message=Bad Request, err="+
					strings.ReplaceAll(err.Error(), "semaphore_test.", "semaphore."))
		}
	}

	if request.Events.items == nil {
		return fmt.Sprintf("%d %q\n", 400, "collectEvalData: invalid input data")
	}

	var features []*exporter.FeatureEvent

	var tracking []*exporter.TrackingEvent

	notIngested, dropped := 0, 0

	for _, event := range request.Events.items {
		if event[kindField] == "tracking" {
			tracked, err := referenceTracking(event)

			switch {
			case err != nil:
				notIngested += boolInt(told)
			default:
				tracking = append(tracking, tracked)
			}

			continue
		}

		key, _ := event[keyField].(string)
		if told && key != publicKey {
			dropped++
			notIngested++

			continue
		}

		featured, err := referenceFeature(event, request.Meta)
		if err != nil {
			notIngested += boolInt(told)

			continue
		}

		features = append(features, featured)
	}

	var out strings.Builder

	fmt.Fprintf(&out, "ingested=%d dropped=%d\n", len(request.Events.items)-notIngested, dropped)

	for _, ev := range features {
		out.WriteString("  " + dumpFeatureEvent(ev) + "\n")
	}

	for _, ev := range tracking {
		out.WriteString("  " + dumpTrackingEvent(ev) + "\n")
	}

	return out.String()
}

// referenceIngest reads and converts the events of the body the way the reference does, without writing them down: the
// cost of the old reading, for the rows that compare what a body costs.
func referenceIngest(body []byte) {
	var request CollectEvalDataRequest

	err := json.Unmarshal(body, &request)
	if err != nil {
		return
	}

	for _, event := range request.Events.items {
		if event[kindField] == "tracking" {
			_, err = referenceTracking(event)
		} else {
			_, err = referenceFeature(event, request.Meta)
		}

		if err != nil {
			continue
		}
	}
}

func boolInt(b bool) int {
	if b {
		return 1
	}

	return 0
}

// generatedEvent builds the JSON of an event from a seed: each field once, in a spelling of its name, with a value
// that is right for it, wrong for it, or odd. A key is never spelled so that two keys of an event are the same
// without case, because the reference takes one of them at random.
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

	f.Fuzz(func(t *testing.T, body []byte) {
		got := describeCollect(t, body)
		want := referenceCollect(body)

		if got == want {
			return
		}

		// the reference takes one of two keys that are the same without case at random: it must agree with itself
		for range referenceRepeats {
			if referenceCollect(body) != want {
				t.Skip("the reference is not deterministic for this body")
			}
		}

		assert.Equal(t, want, got)
	})
}
