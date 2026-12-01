package semaphore_test

import (
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/http"
	"regexp"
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

// referenceMillis is 1 when the creation date is in milliseconds, which the request counts.
func referenceMillis(input int64) int {
	const maxSeconds = 9999999999

	return boolInt(input > maxSeconds)
}

// referenceFeature converts an event, and says whether its creation date was in milliseconds.
func referenceFeature(event map[string]any, meta exporter.FeatureEventMetadata) (*exporter.FeatureEvent, int, error) {
	var featureEv exporter.FeatureEvent

	err := mapstructure.Decode(event, &featureEv)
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

	for _, event := range request.Events.items {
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

	for _, event := range request.Events.items {
		if event[kindField] == "tracking" {
			_, _, err = referenceTracking(event)
		} else {
			_, _, err = referenceFeature(event, request.Meta)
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

	f.Add(caseVariantBody(64))
	f.Add(caseVariantRefusedBody(64))
	f.Add(caseVariantCountedBody(64))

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

// assertAgreesWithReference holds the collector to the reference for a body. What the reference decides the same way
// on every run (the status, the text of an error, the counters, the number of events, a field with no key spelled two
// ways) is compared exactly. The reference takes one of two keys that are the same without case at random, once for
// each event and each flag set that it reads the body for, so the answer of the collector for a flag set is held to the
// values that the reference gave for the same event and the same field, not to one of its answers as a whole: for a
// body of many such events no sample of reference runs holds the one answer that the collector gives.
func assertAgreesWithReference(t *testing.T, body []byte) {
	t.Helper()

	gotText, gotCounted := describeCollect(t, body), describeCounters(t, body)

	// the reference takes one of two keys that are the same without case at random: the answer of the collector for a
	// flag set must be one of the answers that the reference gives for it, event by event and field by field
	text, counted := referenceAnswer(body)
	if gotText+"counters: "+gotCounted == text+"counters: "+counted {
		return
	}

	samples := [modeCount][]string{}

	for mode, part := range modeParts(text, counted) {
		samples[mode] = append(samples[mode], part)
	}

	for range referenceRepeats {
		text, counted = referenceAnswer(body)

		for mode, part := range modeParts(text, counted) {
			samples[mode] = append(samples[mode], part)
		}
	}

	for mode, part := range modeParts(gotText, gotCounted) {
		sampled := samples[mode]

		if !countersAgree(sampled) {
			// the counters are sums over the events, and the reference takes its key for each event on its own: the
			// collector's counters are held to the range that the events' own outcomes allow, and the rest of the
			// answer is compared without the counter line
			assert.True(t, countersInRange(body, mode == 0, part),
				"counters are not in what the reference can give for flag set %d:\n%s", mode, part)

			part = withoutCounters(part)
			sampled = withoutCountersAll(sampled)
		}

		assert.True(t, agreesWithSamples(part, sampled),
			"not what the reference gives for flag set %d, event by event and field by field:\n%s", mode, part)
	}
}

// countersMarker starts the counter line of a part, which no dumped event holds at the start of its own line.
const countersMarker = "counters: "

// countersAgree tells whether every sample has the same counters.
func countersAgree(samples []string) bool {
	for _, sample := range samples {
		if counterLine(sample) != counterLine(samples[0]) {
			return false
		}
	}

	return true
}

func counterLine(part string) string {
	return part[strings.LastIndex(part, countersMarker):]
}

func withoutCounters(part string) string {
	return part[:strings.LastIndex(part, countersMarker)+len(countersMarker)]
}

func withoutCountersAll(parts []string) []string {
	out := make([]string, len(parts))
	for i, part := range parts {
		out[i] = withoutCounters(part)
	}

	return out
}

// countersInRange tells whether the counters of the part (the "invalid=" and "millis=" of one flag set) are in the
// range that the reference can give for the body. The reference counts an event on its own, whatever the other events
// are, so each event is read alone (with the meta of the body) many times: the lower bound of a counter is the sum
// over the events of the least that the event counted in any run, the upper bound is the sum of the most. A body that
// does not split into events is held to nothing more than the counters of the samples.
func countersInRange(body []byte, told bool, part string) bool {
	var gotInvalid, gotMillis int

	line := counterLine(part)

	// the line of the first flag set is led by the name of the set, that of the second is not
	_, values, _ := strings.Cut(line, "invalid=")

	_, err := fmt.Sscanf(values, "%d millis=%d", &gotInvalid, &gotMillis)
	if err != nil {
		return false
	}

	var split struct {
		Meta   json.RawMessage   `json:"meta"`
		Events []json.RawMessage `json:"events"`
	}

	if json.Unmarshal(body, &split) != nil {
		return false
	}

	var lowInvalid, highInvalid, lowMillis, highMillis int

	for _, event := range split.Events {
		alone := `{"events":[` + string(event) + `]}`
		if len(split.Meta) > 0 {
			alone = `{"meta":` + string(split.Meta) + `,"events":[` + string(event) + `]}`
		}

		minInvalid, maxInvalid, minMillis, maxMillis := -1, 0, -1, 0

		for range referenceRepeats {
			_, counted := referenceOne([]byte(alone), told)

			var invalid, millis int

			_, err = fmt.Sscanf(counted, "invalid=%d millis=%d", &invalid, &millis)
			if err != nil {
				return false
			}

			minInvalid, maxInvalid = leastGreatest(minInvalid, maxInvalid, invalid)
			minMillis, maxMillis = leastGreatest(minMillis, maxMillis, millis)
		}

		lowInvalid += minInvalid
		highInvalid += maxInvalid
		lowMillis += minMillis
		highMillis += maxMillis
	}

	return gotInvalid >= lowInvalid && gotInvalid <= highInvalid && gotMillis >= lowMillis && gotMillis <= highMillis
}

// leastGreatest folds a value into a least (-1 when there is none yet) and a greatest.
func leastGreatest(least, greatest, value int) (int, int) {
	if least < 0 || value < least {
		least = value
	}

	return least, max(greatest, value)
}

// fieldMarker finds the start of each field of a dumped event.
var fieldMarker = regexp.MustCompile(
	`(?:^|[ {])(?:kind|contextKind|userKey|creationDate|key|variation|value|default|version|source|metadata|` +
		`context|details)=`)

// pieces splits a line into its fields, so that a field is compared with the same field of the sampled lines.
func pieces(line string) []string {
	starts := fieldMarker.FindAllStringIndex(line, -1)
	if len(starts) == 0 {
		return []string{line}
	}

	out := make([]string, 0, len(starts)+1)
	out = append(out, line[:starts[0][0]])

	for i, loc := range starts {
		end := len(line)
		if i+1 < len(starts) {
			end = starts[i+1][0]
		}

		out = append(out, line[loc[0]:end])
	}

	return out
}

// agreesWithSamples tells whether the part (an answer and its counters for one flag set) is made of what the samples
// hold, line by line: when the samples have as many lines as the part, each line of it is split into fields and each
// field is one of those that a sample has for that line and that place; a line that no sample splits into as many
// fields is one of the sampled lines whole. Samples of other lengths (an event that the reference takes or refuses
// by the key it picks) cannot be lined up: then each line that is not an event is one that a sample has, each event
// is made of fields that a sampled event has in the same place, and the part has no more events than a sample.
func agreesWithSamples(part string, samples []string) bool {
	got := strings.Split(part, "\n")
	rows := make([][]string, len(samples))

	for i, sample := range samples {
		rows[i] = strings.Split(sample, "\n")
	}

	for _, row := range rows {
		if len(row) != len(got) {
			return agreesUnaligned(got, rows)
		}
	}

	pool := variedFields(rows)

	for line := range got {
		if !lineAgrees(got[line], line, rows, pool) {
			return false
		}
	}

	return true
}

// lineAgrees tells whether one line of the part is what the samples give for that line: one of the sampled lines whole,
// or made of fields that a sample has in the same place (or, for a line the samples vary on, that a varying line has).
func lineAgrees(got string, line int, rows [][]string, pool map[[2]int]map[string]struct{}) bool {
	fields := pieces(got)
	seen := make([]map[string]struct{}, len(fields))
	whole := map[string]struct{}{}

	for i := range seen {
		seen[i] = map[string]struct{}{}
	}

	for _, row := range rows {
		whole[row[line]] = struct{}{}

		sampled := pieces(row[line])
		if len(sampled) != len(fields) {
			continue
		}

		for i, piece := range sampled {
			seen[i][piece] = struct{}{}
		}
	}

	if _, ok := whole[got]; ok {
		return true
	}

	for i, piece := range fields {
		if _, ok := seen[i][piece]; ok {
			continue
		}

		// a line that the samples gave in more than one way is the one of an event with keys that are the same
		// without case: the reference took one of them for each event at random, so a sample set may have missed
		// the value of this event that the same field of another such event shows
		_, varied := pool[[2]int{len(fields), i}][piece]
		if len(whole) < 2 || !varied {
			return false
		}
	}

	return true
}

// variedFields is the set of pieces, by the number of fields of a line and the place of the piece, that the samples
// gave for the lines on which they do not all agree.
func variedFields(rows [][]string) map[[2]int]map[string]struct{} {
	pool := map[[2]int]map[string]struct{}{}

	for line := range rows[0] {
		whole := map[string]struct{}{}
		for _, row := range rows {
			whole[row[line]] = struct{}{}
		}

		if len(whole) < 2 {
			continue
		}

		for _, row := range rows {
			sampled := pieces(row[line])
			for i, piece := range sampled {
				key := [2]int{len(sampled), i}
				if pool[key] == nil {
					pool[key] = map[string]struct{}{}
				}

				pool[key][piece] = struct{}{}
			}
		}
	}

	return pool
}

// modeCount is the number of flag sets a body is read for: one that tells and is public, and a plain one.
const modeCount = 2

// modeParts splits the answer and the counters of a body into the parts of the two flag sets.
func modeParts(text, counted string) [modeCount]string {
	const second = "told=false: "

	var parts [modeCount]string

	textFirst, textSecond, _ := strings.Cut(text, second)
	countFirst, countSecond, _ := strings.Cut(counted, second)

	parts[0] = textFirst + "counters: " + countFirst
	parts[1] = textSecond + "counters: " + countSecond

	return parts
}

// agreesUnaligned is [agreesWithSamples] for samples whose lines do not line up with the lines of the part.
func agreesUnaligned(got []string, rows [][]string) bool {
	const eventIndent = "  "

	others := map[string]struct{}{}
	fields := map[[2]int]map[string]struct{}{}
	most := 0

	for _, row := range rows {
		events := 0

		for _, line := range row {
			if !strings.HasPrefix(line, eventIndent) {
				others[line] = struct{}{}

				continue
			}

			events++

			sampled := pieces(line)
			for i, piece := range sampled {
				key := [2]int{len(sampled), i}
				if fields[key] == nil {
					fields[key] = map[string]struct{}{}
				}

				fields[key][piece] = struct{}{}
			}
		}

		most = max(most, events)
	}

	events := 0

	for _, line := range got {
		if !strings.HasPrefix(line, eventIndent) {
			if _, ok := others[line]; !ok {
				return false
			}

			continue
		}

		events++

		sampled := pieces(line)
		for i, piece := range sampled {
			if _, ok := fields[[2]int{len(sampled), i}][piece]; !ok {
				return false
			}
		}
	}

	return events <= most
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
