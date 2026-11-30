package semaphore_test

import (
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"sort"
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

func (r *recordingSet) HasFlag(key string) bool { return key == publicKey }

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

// setResolver gives every key the same flag set.
type setResolver struct {
	service.FlagSetResolver

	set service.FlagSet
}

//nolint:ireturn // the seam of the HTTP layer
func (r setResolver) FlagSet(string) (service.FlagSet, error) { return r.set, nil }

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
			s := &toldSet{recordingSet: recordingSet{told: true}}
			set, features, tracking, dropped = s, func() []*exporter.FeatureEvent { return s.features },
				func() []*exporter.TrackingEvent { return s.tracking }, func() int { return s.dropped }
		} else {
			s := &plainSet{}
			set, features, tracking, dropped = s, func() []*exporter.FeatureEvent { return s.features },
				func() []*exporter.TrackingEvent { return s.tracking }, func() int { return s.dropped }
		}

		ctrl := controller.NewCollectEvalData(setResolver{set: set}, &metric.Metrics{}, 0)
		got, err := ctrl.Handle(tb.Context(), &controller.CollectEvalDataInput{
			Request: controller.NewRequest("", protocol.MIMEApplicationJSON), RawBody: body,
		})

		fmt.Fprintf(&out, "told=%t: ", told)

		if err != nil {
			var httpErr *helper.HTTPError

			if errors.As(err, &httpErr) {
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

// plainSet is a flag set that is not the public one and does not tell.
type plainSet struct {
	service.FlagSet

	features []*exporter.FeatureEvent
	tracking []*exporter.TrackingEvent
	dropped  int
}

func (p *plainSet) CollectEventData(event *exporter.FeatureEvent) { p.features = append(p.features, event) }

func (p *plainSet) CollectTrackingEventData(event *exporter.TrackingEvent) {
	p.tracking = append(p.tracking, event)
}

func dumpFeatureEvent(ev *exporter.FeatureEvent) string {
	var sb strings.Builder

	fmt.Fprintf(&sb, "feature{kind=%q contextKind=%q userKey=%q creationDate=%d key=%q variation=%q value=",
		ev.Kind, ev.ContextKind, ev.UserKey, ev.CreationDate, ev.Key, ev.Variation)
	dumpValue(&sb, ev.Value)
	fmt.Fprintf(&sb, " default=%t version=%q source=%q metadata=", ev.Default, ev.Version, ev.Source)
	dumpMap(&sb, ev.Metadata)
	sb.WriteString("}")

	return sb.String()
}

func dumpTrackingEvent(ev *exporter.TrackingEvent) string {
	var sb strings.Builder

	fmt.Fprintf(&sb, "tracking{kind=%q contextKind=%q userKey=%q creationDate=%d key=%q context=",
		ev.Kind, ev.ContextKind, ev.UserKey, ev.CreationDate, ev.Key)
	dumpMap(&sb, ev.EvaluationContext)
	sb.WriteString(" details=")
	dumpMap(&sb, ev.TrackingDetails)
	sb.WriteString("}")

	return sb.String()
}

// dumpMap writes a map with its keys in order, nil apart from empty.
func dumpMap(sb *strings.Builder, m map[string]any) {
	if m == nil {
		sb.WriteString("nilmap")

		return
	}

	keys := make([]string, 0, len(m))
	for key := range m {
		keys = append(keys, key)
	}

	sort.Strings(keys)

	sb.WriteString("map{")

	for i, key := range keys {
		if i > 0 {
			sb.WriteString(" ")
		}

		fmt.Fprintf(sb, "%q:", key)
		dumpValue(sb, m[key])
	}

	sb.WriteString("}")
}

// dumpValue writes a decoded JSON value with its Go type.
func dumpValue(sb *strings.Builder, value any) {
	switch typed := value.(type) {
	case nil:
		sb.WriteString("nil")
	case string:
		fmt.Fprintf(sb, "string(%q)", typed)
	case float64:
		sb.WriteString("float64(" + strconv.FormatFloat(typed, 'g', -1, 64) + ")")

		if math.Signbit(typed) && typed == 0 {
			sb.WriteString("negzero")
		}
	case bool:
		fmt.Fprintf(sb, "bool(%t)", typed)
	case map[string]any:
		dumpMap(sb, typed)
	case []any:
		sb.WriteString("slice[")

		for i, item := range typed {
			if i > 0 {
				sb.WriteString(" ")
			}

			dumpValue(sb, item)
		}

		sb.WriteString("]")
	default:
		fmt.Fprintf(sb, "%T(%v)", typed, typed)
	}
}

// collectRecorded are the rows of the recorded bodies: the answer of the collector for each, from the outputs file.
type collectRecorded struct {
	name       string
	body       []byte
	wantResult string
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
