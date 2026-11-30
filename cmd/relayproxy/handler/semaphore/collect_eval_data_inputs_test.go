package semaphore_test

import (
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	controller "github.com/blackbirdworks/semaphore/cmd/relayproxy/handler/semaphore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/helper"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/metric"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/service"
	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/internal/protocol"
	"github.com/blackbirdworks/semaphore/testhelpers/fixture"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

//go:embed testdata/fixtures
var collectFixtures embed.FS

const (
	collectInputsFile  = "collect_inputs/inputs.json"
	collectOutputsFile = "collect_inputs/outputs.json"
)

// collectInput is a body that was sent to the collector of the version that read events with a generic decoder, the
// recorded answer of that version is in the outputs file under the same name. A body that is not valid UTF-8 is
// kept as a Go string literal, because JSON cannot hold its bytes.
type collectInput struct {
	Name       string `json:"name"`
	Body       string `json:"body"`
	BodyQuoted string `json:"bodyQuoted"`
}

func (c collectInput) bytes(tb testing.TB) []byte {
	tb.Helper()

	if c.BodyQuoted == "" {
		return []byte(c.Body)
	}

	body, err := strconv.Unquote(c.BodyQuoted)
	require.NoError(tb, err)

	return []byte(body)
}

// recordingSet is a flag set that keeps every event it is given. It is the public flag set of the flag "pub" and
// tells whether it accepted an event when told is true, a plain flag set otherwise.
type recordingSet struct {
	service.FlagSet

	features []*exporter.FeatureEvent
	tracking []*exporter.TrackingEvent
	dropped  int
	told     bool
}

func (r *recordingSet) CollectEventData(event *exporter.FeatureEvent) {
	r.features = append(r.features, event)
}

func (r *recordingSet) CollectTrackingEventData(event *exporter.TrackingEvent) {
	r.tracking = append(r.tracking, event)
}

func (r *recordingSet) IsPublic() bool { return r.told }

func (*recordingSet) HasFlag(key string) bool { return key == publicKey }

func (r *recordingSet) DropNotPublic(count int) { r.dropped += count }

// toldSet is the public flag set of the rows: it tells what it accepted, as the flag sets of the v2 core do.
type toldSet struct{ recordingSet }

func (r *toldSet) AcceptEventData(event *exporter.FeatureEvent) bool {
	r.CollectEventData(event)

	return true
}

func (r *toldSet) AcceptTrackingEventData(event *exporter.TrackingEvent) bool {
	r.CollectTrackingEventData(event)

	return true
}

// describeCollect is what a body does to the collector: the answer, and the events as the exporters get them, with
// the type of every value. It is run once for a flag set that tells and is public, once for a plain one.
func describeCollect(tb testing.TB, body []byte) string {
	tb.Helper()

	var out strings.Builder

	for _, told := range []bool{true, false} {
		var (
			set      service.FlagSet
			features func() []*exporter.FeatureEvent
			tracking func() []*exporter.TrackingEvent
			dropped  func() int
		)

		if told {
			s := &toldSet{recordingSet{told: true}}
			set, features, tracking, dropped = s, func() []*exporter.FeatureEvent { return s.features },
				func() []*exporter.TrackingEvent { return s.tracking }, func() int { return s.dropped }
		} else {
			s := &plainSet{}
			set, features, tracking, dropped = s, func() []*exporter.FeatureEvent { return s.features },
				func() []*exporter.TrackingEvent { return s.tracking }, func() int { return s.dropped }
		}

		ctrl := controller.NewCollectEvalData(publicResolver{set: set}, &metric.Metrics{}, 0)
		got, err := ctrl.Handle(tb.Context(), &controller.CollectEvalDataInput{
			Request: controller.NewRequest("", protocol.MIMEApplicationJSON), RawBody: body,
		})

		fmt.Fprintf(&out, "told=%t: ", told)

		if err != nil {
			if httpErr, ok := errors.AsType[*helper.HTTPError](err); ok {
				fmt.Fprintf(&out, "%d %q\n", httpErr.Code, httpErr.Message)
			} else {
				fmt.Fprintf(&out, "error %q\n", err.Error())
			}

			continue
		}

		fmt.Fprintf(&out, "ingested=%d dropped=%d\n", got.Body.IngestedContentCount, dropped())

		for _, ev := range features() {
			out.WriteString("  " + dumpFeatureEvent(ev) + "\n")
		}

		for _, ev := range tracking() {
			out.WriteString("  " + dumpTrackingEvent(ev) + "\n")
		}
	}

	return out.String()
}

// describeCounters is what the request tells about the events it did not take as they were: the number of events that
// could not be converted and of creation dates in milliseconds, from the line the request logs ("invalid=0 millis=0"
// when it logs none). It runs as describeCollect does, once for a flag set that tells and is public, once for a plain
// one.
func describeCounters(t *testing.T, body []byte) string {
	t.Helper()

	var out strings.Builder

	for _, told := range []bool{true, false} {
		var set service.FlagSet = &plainSet{}
		if told {
			set = &toldSet{recordingSet{told: true}}
		}

		logger, logs := slogutil.NewObserver(slog.LevelDebug)
		ctrl := controller.NewCollectEvalData(publicResolver{set: set}, &metric.Metrics{}, 0)
		_, err := ctrl.Handle(requestContext(t, logger, "req-1"), &controller.CollectEvalDataInput{
			Request: controller.NewRequest("", protocol.MIMEApplicationJSON), RawBody: body,
		})

		fmt.Fprintf(&out, "told=%t: ", told)

		invalid, millis := int64(0), int64(0)

		if err == nil {
			for _, entry := range logs.All() {
				invalid += loggedCount(entry.ContextMap(), "invalid")
				millis += loggedCount(entry.ContextMap(), "creationDateInMilliseconds")
			}
		}

		fmt.Fprintf(&out, "invalid=%d millis=%d\n", invalid, millis)
	}

	return out.String()
}

func loggedCount(fields map[string]any, name string) int64 {
	count, _ := fields[name].(int64)

	return count
}

// plainSet is a flag set that is not the public one and does not tell.
type plainSet struct {
	service.FlagSet

	features []*exporter.FeatureEvent
	tracking []*exporter.TrackingEvent
	dropped  int
}

func (p *plainSet) CollectEventData(event *exporter.FeatureEvent) {
	p.features = append(p.features, event)
}

func (p *plainSet) CollectTrackingEventData(event *exporter.TrackingEvent) {
	p.tracking = append(p.tracking, event)
}

func dumpFeatureEvent(event *exporter.FeatureEvent) string {
	var out strings.Builder

	fmt.Fprintf(&out, "feature{kind=%q contextKind=%q userKey=%q creationDate=%d key=%q variation=%q value=",
		event.Kind, event.ContextKind, event.UserKey, event.CreationDate, event.Key, event.Variation)
	dumpValue(&out, event.Value)
	fmt.Fprintf(&out, " default=%t version=%q source=%q metadata=", event.Default, event.Version, event.Source)
	dumpMap(&out, event.Metadata)
	out.WriteString("}")

	return out.String()
}

func dumpTrackingEvent(event *exporter.TrackingEvent) string {
	var out strings.Builder

	fmt.Fprintf(&out, "tracking{kind=%q contextKind=%q userKey=%q creationDate=%d key=%q context=",
		event.Kind, event.ContextKind, event.UserKey, event.CreationDate, event.Key)
	dumpMap(&out, event.EvaluationContext)
	out.WriteString(" details=")
	dumpMap(&out, event.TrackingDetails)
	out.WriteString("}")

	return out.String()
}

// dumpMap writes a map with its keys in order, nil apart from empty.
func dumpMap(out *strings.Builder, entries map[string]any) {
	if entries == nil {
		out.WriteString("nilmap")

		return
	}

	keys := make([]string, 0, len(entries))
	for key := range entries {
		keys = append(keys, key)
	}

	slices.Sort(keys)

	out.WriteString("map{")

	for i, key := range keys {
		if i > 0 {
			out.WriteString(" ")
		}

		fmt.Fprintf(out, "%q:", key)
		dumpValue(out, entries[key])
	}

	out.WriteString("}")
}

// dumpValue writes a decoded JSON value with its Go type.
func dumpValue(out *strings.Builder, value any) {
	switch typed := value.(type) {
	case nil:
		out.WriteString("nil")
	case string:
		fmt.Fprintf(out, "string(%q)", typed)
	case float64:
		out.WriteString("float64(" + strconv.FormatFloat(typed, 'g', -1, 64) + ")")

		if math.Signbit(typed) && typed == 0 {
			out.WriteString("negzero")
		}
	case bool:
		fmt.Fprintf(out, "bool(%t)", typed)
	case map[string]any:
		dumpMap(out, typed)
	case []any:
		out.WriteString("slice[")

		for i, item := range typed {
			if i > 0 {
				out.WriteString(" ")
			}

			dumpValue(out, item)
		}

		out.WriteString("]")
	default:
		fmt.Fprintf(out, "%T(%v)", typed, typed)
	}
}

// collectRecorded are the rows of the recorded bodies: the answer of the collector for each, from the outputs file.
type collectRecorded struct {
	name       string
	wantResult string
	body       []byte
}

// recordedCollectRows reads the bodies and the answers recorded from the version that decoded events with a generic
// decoder. With UPDATE_FIXTURES set it records the answers of this version instead.
func recordedCollectRows(tb testing.TB) []collectRecorded {
	tb.Helper()

	inputs := *fixture.JSON[[]collectInput](tb, collectFixtures, collectInputsFile)

	if os.Getenv(fixture.UpdateEnv) != "" {
		results := make(map[string]string, len(inputs))
		for _, in := range inputs {
			results[in.Name] = describeCollect(tb, in.bytes(tb))
		}

		data, err := json.MarshalIndent(results, "", " ")
		require.NoError(tb, err)
		fixture.Assert(tb, collectFixtures, collectOutputsFile, string(data)+"\n")
	}

	outputs := *fixture.JSON[map[string]string](tb, collectFixtures, collectOutputsFile)
	rows := make([]collectRecorded, 0, len(inputs))

	for _, in := range inputs {
		want, ok := outputs[in.Name]
		require.True(tb, ok, "no recorded answer for %q", in.Name)

		rows = append(rows, collectRecorded{name: in.Name, body: in.bytes(tb), wantResult: want})
	}

	require.Len(tb, outputs, len(rows))

	return rows
}

// Capabilities states what the stub has: nothing of the flag set it wraps.
func (r *recordingSet) Capabilities() service.FlagSetCapabilities {
	return service.FlagSetCapabilities{Public: r}
}

// Capabilities states that the stub has no optional behaviour, whatever the flag set it wraps has.
func (*plainSet) Capabilities() service.FlagSetCapabilities {
	return service.FlagSetCapabilities{}
}

// Capabilities states that the set is the public one and tells what it accepted.
func (r *toldSet) Capabilities() service.FlagSetCapabilities {
	return service.FlagSetCapabilities{Public: r, Events: r}
}
