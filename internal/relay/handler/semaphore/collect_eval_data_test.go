package semaphore_test

import (
	"bytes"
	"context"
	"embed"
	"encoding/json/v2"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"math/big"
	"net/http"
	"net/http/httptest"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/blackbirdworks/huma-middleware/middleware/logging"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore"
	"github.com/blackbirdworks/semaphore/exporter"
	controller "github.com/blackbirdworks/semaphore/internal/relay/handler/semaphore"
	"github.com/blackbirdworks/semaphore/internal/relay/helper"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/internal/relay/testhelpers/relaymock"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
	"github.com/blackbirdworks/semaphore/testhelpers/fixture"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

// overBoundsDump stands for a member over the bounds of an event: the event is refused by the queue whatever it
// holds there, and the collector does not build it.
const overBoundsDump = "over the bounds"

const (
	collectEvalDataValid = "/collect_eval_data/valid_response.json"
	invalidExportedData  = "Invalid exported data"
)

const (
	wantEvalEvent = "{\"kind\":\"feature\",\"contextKind\":\"user\",\"userKey\":\"94a25909-20d8-40cc-8500-fee99b" +
		"569345\",\"creationDate\":1680246000,\"key\":\"my-feature-flag\",\"variation\":\"admin-variation\",\"value\":" +
		"\"string\",\"default\":false,\"version\":\"v1.0.0\",\"source\":\"PROVIDER_CACHE\",\"metadata\":{\"environment" +
		"\":\"production\",\"sdkVersion\":\"v1.0.0\",\"source\":\"my-source\",\"timestamp\":1680246000}}\n"
	wantTrackingEvent = "{\"kind\":\"tracking\",\"contextKind\":\"user\",\"userKey\":\"94a25909-20d8-40cc-8500-fee99" +
		"b569345\",\"creationDate\":1680246020,\"key\":\"my-feature-flag\",\"evaluationContext\":{\"admin\":true,\"name" +
		"\":\"john doe\",\"targetingKey\":\"94a25909-20d8-40cc-8500-fee99b569345\"},\"trackingEventDetails\":{\"value\"" +
		":\"string\",\"version\":\"v1.0.0\"}}\n"
)

const (
	collectInputsFile  = "collect_inputs/inputs.json"
	collectOutputsFile = "collect_inputs/outputs.json"
)

const (
	// hostileDepth is the nesting of the deep rows, under the 10,000 levels the JSON decoder allows.
	hostileDepth = 9000
	eventsOpen   = `{"events":[{"kind":"`
	eventsClose  = `}]}`
)

// A caller with a key that ships in a client can send one request of the largest size the relay accepts, so that
// request must cost time and memory in proportion to its size, and not more than the old reading cost. The rows send
// the shapes that make a decoder work harder than its input: nesting around a large string, many spellings of the
// name of one field, a key repeated a million times, keys that are not ASCII, a huge map, an element with a hundred
// thousand unknown fields.

const (
	mebibyte = 1 << 20
	// hostileMaxEvents lets the row of many small events through the limit of the count of events.
	hostileMaxEvents = 1 << 20
)

//go:embed testdata/fixtures
var collectFixtures embed.FS

type collectEvalDataWant struct {
	bodyFile          string
	errorMsg          string
	collectedDataFile string
	httpCode          int
	errorCode         int
	lines             int
	handlerErr        bool
}

type collectEvalDataArgs struct {
	bodyFile string
}

type collectEvalDataCase struct {
	name   string
	args   collectEvalDataArgs
	apiKey string
	want   collectEvalDataWant
	named  bool
}

// cancelingSet is a flag set that cancels the context of its request while it takes its cancelAfter-th event (never
// when that is 0) and counts the events it was given, so that a test ends a request at a known event without a clock
// or a second goroutine.
type cancelingSet struct {
	service.FlagSet

	cancel      context.CancelFunc
	cancelAfter int
	seen        atomic.Int64
}

// collectInput is a body that was sent to the collector of the version that read events with a generic decoder, the
// recorded answer of that version is in the outputs file under the same name. A body that is not valid UTF-8 is
// kept as a Go string literal, because JSON cannot hold its bytes.
type collectInput struct {
	Name       string `json:"name"`
	Body       string `json:"body"`
	BodyQuoted string `json:"bodyQuoted"`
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

// toldSet is the public flag set of the rows: it tells what it accepted, as the flag sets of the v2 core do.
type toldSet struct{ recordingSet }

// plainSet is a flag set that is not the public one and does not tell.
type plainSet struct {
	service.FlagSet

	features []*exporter.FeatureEvent
	tracking []*exporter.TrackingEvent
	dropped  int
}

// collectRecorded are the rows of the recorded bodies: the answer of the collector for each, from the outputs file.
type collectRecorded struct {
	name       string
	wantResult string
	body       []byte
}

// hostileShape builds a request body of about the given number of bytes in one shape that a caller can send to make
// a decoder work harder than the size of its body: the body must cost time and memory in proportion to its size.
type hostileShape struct {
	build func(size int) []byte
	name  string
}

// discardSet is a flag set that takes every event and keeps none.
type discardSet struct{ service.FlagSet }

// requestContext returns the context of a request that went through the request logger, as the relay proxy installs
// it: the logger of the context writes to logger and carries the request ID.
func requestContext(t *testing.T, logger *slog.Logger, requestID string) context.Context {
	t.Helper()

	var served *http.Request

	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", nil)
	req.Header.Set("X-Request-ID", requestID)
	logging.Handler(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) { served = r }),
		logging.WithLogger(logger)).ServeHTTP(httptest.NewRecorder(), req)

	return served.Context()
}

func runCollectEvalDataTests(t *testing.T, tests []collectEvalDataCase) {
	t.Helper()

	for i := range tests {
		tt := &tests[i]
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			exporterFile, err := os.CreateTemp(t.TempDir(), "exporter.json")
			require.NoError(t, err)
			// closed before the removal below (a file that is open cannot be removed on Windows): the exporter opens it
			// again by name
			require.NoError(t, exporterFile.Close())

			defer func() { assert.NoError(t, os.Remove(exporterFile.Name())) }()

			cfg := relaymock.FileConfig(configFlagsLocation)
			cfg.DataExporters = []semaphore.DataExporter{relaymock.FileExporter(exporterFile.Name(), "")}
			flagsetManager := newCollectFlagSets(t, tt.named, &cfg)

			ctrl := controller.NewCollectEvalData(
				flagsetManager,
				&metric.Metrics{},
				controller.DefaultCollectorMaxEvents,
			)

			// read wantBody request file
			var bodyReq []byte

			if tt.args.bodyFile != "" {
				var readFileErr error

				bodyReq, readFileErr = os.ReadFile(tt.args.bodyFile)
				require.NoError(t, readFileErr, requestWantBodyFileMissing, tt.args.bodyFile)
			}

			logger, logs := slogutil.NewObserver(slog.LevelDebug)
			out, handlerErr := ctrl.Handle(requestContext(t, logger, "req-1"), &controller.CollectEvalDataInput{
				Request: controller.NewRequest(tt.apiKey, protocol.MIMEApplicationJSON),
				RawBody: bodyReq,
			})

			// the lines of the handler go through the logger of the request, with its request ID.
			require.Len(t, logs.All(), tt.want.lines)

			for _, entry := range logs.All() {
				assert.Equal(t, slog.LevelDebug, entry.Level)
				assert.Equal(t, "req-1", entry.ContextMap()["request_id"])
			}

			if tt.want.handlerErr {
				assertCollectEvalDataHandlerError(t, handlerErr, tt.want.errorCode, tt.want.errorMsg)

				return
			}

			flagsetManager.Close()

			wantBody, err := os.ReadFile(tt.want.bodyFile)
			require.NoError(t, err)
			wantCollectData, err := os.ReadFile(tt.want.collectedDataFile)
			require.NoError(t, err)
			exportedData, err := os.ReadFile(exporterFile.Name())
			require.NoError(t, err)

			// replace the timestamps in the response
			regex := regexp.MustCompile(tenDigitsPattern)
			replacedStr := regex.ReplaceAllString(jsonOf(t, out.Body), fixedTimestamp)

			// validate the result
			require.NoError(t, err, impossibleTheExpectedWantBody, tt.want.bodyFile)
			assert.Equal(t, http.StatusOK, tt.want.httpCode, invalidHTTPCode)
			assert.JSONEq(t, string(wantBody), replacedStr, invalidResponseWantBody)
			assert.JSONEq(t, string(wantCollectData), string(exportedData), invalidExportedData)
		})
	}
}

func Test_collect_eval_data_Handler(t *testing.T) {
	t.Parallel()

	runCollectEvalDataTests(t, []collectEvalDataCase{
		{
			name: "valid usecase",
			args: collectEvalDataArgs{
				bodyFile: testdataDir + "/collect_eval_data/valid_request.json",
			},
			want: collectEvalDataWant{
				httpCode:          http.StatusOK,
				bodyFile:          testdataDir + collectEvalDataValid,
				collectedDataFile: testdataDir + "/collect_eval_data/valid_collected_data.json",
			},
		},
		{
			name:   "valid usecase flagset",
			apiKey: fixtures.PlaceholderTest,
			named:  true,
			args: collectEvalDataArgs{
				bodyFile: testdataDir + "/collect_eval_data/valid_request.json",
			},
			want: collectEvalDataWant{
				httpCode:          http.StatusOK,
				bodyFile:          testdataDir + collectEvalDataValid,
				collectedDataFile: testdataDir + "/collect_eval_data/valid_collected_data.json",
			},
		},
		{
			name: "valid with source field",
			args: collectEvalDataArgs{
				bodyFile: testdataDir + "/collect_eval_data/request_with_source_field.json",
			},
			want: collectEvalDataWant{
				httpCode:          http.StatusOK,
				bodyFile:          testdataDir + collectEvalDataValid,
				collectedDataFile: testdataDir + "/collect_eval_data/collected_data_with_source_field.json",
			},
		},
		{
			name:   "valid with source field flagset",
			apiKey: fixtures.PlaceholderTest,
			named:  true,
			args: collectEvalDataArgs{
				bodyFile: testdataDir + "/collect_eval_data/request_with_source_field.json",
			},
			want: collectEvalDataWant{
				httpCode:          http.StatusOK,
				bodyFile:          testdataDir + collectEvalDataValid,
				collectedDataFile: testdataDir + "/collect_eval_data/collected_data_with_source_field.json",
			},
		},
	})
}

func Test_collect_eval_data_Handler_ErrorsAndMetadata(t *testing.T) {
	t.Parallel()

	runCollectEvalDataTests(t, []collectEvalDataCase{
		{
			name: "invalid json",
			args: collectEvalDataArgs{
				bodyFile: testdataDir + "/collect_eval_data/invalid_request.json",
			},
			want: collectEvalDataWant{
				handlerErr: true,
				httpCode:   http.StatusBadRequest,
				errorMsg:   "collectEvalData: invalid input data",
				errorCode:  http.StatusBadRequest,
			},
		},
		{
			name: "invalid data field",
			args: collectEvalDataArgs{
				bodyFile: testdataDir + "/collect_eval_data/invalid_request_data_null.json",
			},
			want: collectEvalDataWant{
				handlerErr: true,
				httpCode:   http.StatusBadRequest,
				errorMsg:   invalidInput,
				errorCode:  http.StatusBadRequest,
			},
		},
		{
			name: "be sure that the creation date is a unix timestamp",
			args: collectEvalDataArgs{
				testdataDir + "/collect_eval_data/valid_request_with_timestamp_ms.json",
			},
			want: collectEvalDataWant{
				httpCode:          http.StatusOK,
				bodyFile:          testdataDir + collectEvalDataValid,
				collectedDataFile: testdataDir + "/collect_eval_data/valid_collected_data_with_timestamp_ms.json",
				lines:             1,
			},
		},
		{
			name: "should have the metadata in the exporter",
			args: collectEvalDataArgs{
				testdataDir + "/collect_eval_data/valid_request_metadata.json",
			},
			want: collectEvalDataWant{
				httpCode:          http.StatusOK,
				bodyFile:          testdataDir + collectEvalDataValid,
				collectedDataFile: testdataDir + "/collect_eval_data/valid_collected_data_metadata.json",
			},
		},
	})
}

// newCollectFlagSets serves the configuration as the default flag set, or as the flag set of fixtures.PlaceholderTest.
func newCollectFlagSets(tb testing.TB, named bool, cfg *semaphore.Config) *relaymock.FlagSets {
	tb.Helper()

	if !named {
		return relaymock.NewDefault(tb, cfg)
	}

	return relaymock.NewNamed(tb, relaymock.Named{APIKeys: []string{fixtures.PlaceholderTest}, Config: *cfg})
}

// assertCollectEvalDataHandlerError asserts that the handler returned the
// expected error, supporting both helper.HTTPError and plain error values.
func assertCollectEvalDataHandlerError(t *testing.T, handlerErr error, errorCode int, errorMsg string) {
	t.Helper()
	require.Error(t, handlerErr, handlerShouldReturnAn)

	httpErr := &helper.HTTPError{}

	ok := errors.As(handlerErr, &httpErr)
	if !ok {
		assert.Equal(t, errorMsg, handlerErr.Error())

		return
	}

	assert.Equal(t, errorCode, httpErr.Code)
	assert.Equal(t, errorMsg, httpErr.Message)
}

func (s *cancelingSet) CollectEventData(*exporter.FeatureEvent) {
	if s.seen.Add(1) == int64(s.cancelAfter) {
		s.cancel()
	}
}

func (*cancelingSet) CollectTrackingEventData(*exporter.TrackingEvent) {}

// Capabilities states that the stub has no optional behaviour.
func (*cancelingSet) Capabilities() service.FlagSetCapabilities { return service.FlagSetCapabilities{} }

// The request of a caller that went away stops the collector: the events after the stop are not taken, and the error
// says how far it got. The context is a real one, cancelled before the request or from inside it while it takes the
// twentieth of 200 events: how often the collector looks at the context is not part of the answer.
func TestCollectEvalData_Handler_cancellation(t *testing.T) {
	t.Parallel()

	const events = 200

	tests := []struct {
		name         string
		cancelAfter  int
		cancelBefore bool
		wantSeenZero bool
	}{
		{name: "cancelled before the request: no event is taken", cancelBefore: true, wantSeenZero: true},
		{name: "cancelled while the twentieth event is taken: the others are not", cancelAfter: 20},
	}

	event := `{"kind":"feature","contextKind":"user","userKey":"u","creationDate":1680246000,"key":"f","variation":"` +
		`v","value":"true","default":false,"version":"1","source":"PROVIDER_CACHE"}`
	body := `{"events":[` + strings.Repeat(event+",", events-1) + event + `]}`
	processed := regexp.MustCompile(`^context cancelled after processing (\d+)/200 events: `)

	for i := range tests {
		tt := &tests[i]
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			set := &cancelingSet{cancel: cancel, cancelAfter: tt.cancelAfter}
			if tt.cancelBefore {
				cancel()
			}

			ctrl := controller.NewCollectEvalData(publicResolver{set: set}, &metric.Metrics{}, 0)
			_, err := ctrl.Handle(ctx, &controller.CollectEvalDataInput{
				Request: controller.NewRequest("", protocol.MIMEApplicationJSON), RawBody: []byte(body),
			})

			require.ErrorIs(t, err, context.Canceled)

			match := processed.FindStringSubmatch(err.Error())
			require.NotNil(t, match, "the message: %v", err)

			taken, convErr := strconv.Atoi(match[1])
			require.NoError(t, convErr)

			seen := int(set.seen.Load())

			// Equal, not <=: CollectEvalData.Handle takes the events one after the other in a single loop on the
			// calling goroutine, and the count in the message is the loop index. A concurrent collector would
			// have to change this line.
			assert.Equal(t, seen, taken, "the count in the message is the count of events taken")
			assert.Less(t, seen, events, "the events after the stop are not taken")

			if tt.wantSeenZero {
				assert.Zero(t, seen)

				return
			}

			assert.GreaterOrEqual(t, seen, tt.cancelAfter, "the events up to the cancellation are taken")
		})
	}
}

func Test_collect_tracking_and_evaluation_events(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		apiKey       string
		wantEval     string
		wantTracking string
		named        bool
	}{
		{
			name:         fixtures.DefaultMode,
			wantEval:     wantEvalEvent,
			wantTracking: wantTrackingEvent,
		},
		{
			name:         fixtures.FlagsetMode,
			apiKey:       fixtures.PlaceholderTest,
			named:        true,
			wantEval:     wantEvalEvent,
			wantTracking: wantTrackingEvent,
		},
	}

	for i := range tests {
		tt := &tests[i]
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			evalExporter, err := os.CreateTemp(t.TempDir(), "evalExport.json")
			require.NoError(t, err)
			trackingExporter, err := os.CreateTemp(t.TempDir(), "trackExport.json")
			require.NoError(t, err)

			defer func() {
				//nolint:errcheck // best-effort cleanup in test teardown
				_ = os.Remove(evalExporter.Name())
				//nolint:errcheck // best-effort cleanup in test teardown
				_ = os.Remove(trackingExporter.Name())
			}()

			cfg := relaymock.FileConfig(configFlagsLocation)
			cfg.DataExporters = []semaphore.DataExporter{
				relaymock.FileExporter(evalExporter.Name(), ""),
				relaymock.FileExporter(trackingExporter.Name(), semaphore.TrackingEventExporter),
			}
			flagsetManager := newCollectFlagSets(t, tt.named, &cfg)

			ctrl := controller.NewCollectEvalData(
				flagsetManager,
				&metric.Metrics{},
				controller.DefaultCollectorMaxEvents,
			)
			bodyReq, err := os.ReadFile(
				testdataDir + "/collect_eval_data/valid_request_mix_tracking_evaluation.json")
			require.NoError(t, err)
			_, handlerErr := ctrl.Handle(t.Context(), &controller.CollectEvalDataInput{
				Request: controller.NewRequest(tt.apiKey, protocol.MIMEApplicationJSON),
				RawBody: bodyReq,
			})
			require.NoError(t, handlerErr)
			flagsetManager.Close()

			evalEvents, err := os.ReadFile(evalExporter.Name())
			require.NoError(t, err)
			assert.JSONEq(t, tt.wantEval, string(evalEvents), invalidExportedData)

			trackingEvents, err := os.ReadFile(trackingExporter.Name())
			require.NoError(t, err)
			assert.JSONEq(t, tt.wantTracking, string(trackingEvents), invalidExportedData)
		})
	}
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

func (r *recordingSet) CollectEventData(event *exporter.FeatureEvent) {
	r.features = append(r.features, event)
}

func (r *recordingSet) CollectTrackingEventData(event *exporter.TrackingEvent) {
	r.tracking = append(r.tracking, event)
}

func (r *recordingSet) IsPublic() bool { return r.told }

func (*recordingSet) HasFlag(key string) bool { return key == publicKey }

func (r *recordingSet) DropNotPublic(count int) { r.dropped += count }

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

		ctrl := controller.NewCollectEvalData(
			publicResolver{set: set}, &metric.Metrics{}, 0)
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
			_, _ = out.WriteString("  " + dumpFeatureEvent(ev) + "\n")
		}

		for _, ev := range tracking() {
			_, _ = out.WriteString("  " + dumpTrackingEvent(ev) + "\n")
		}
	}

	// encoding/json/v2 words an error with "cannot" or "unable to", chosen at random for each process
	return strings.ReplaceAll(out.String(), "json: unable to ", "json: cannot ")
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
		ctrl := controller.NewCollectEvalData(
			publicResolver{set: set}, &metric.Metrics{}, 0)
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
	//nolint:errcheck // optional type assertion in test fake or helper
	count, _ := fields[name].(int64)

	return count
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

	var probe exporter.FeatureEvent

	probe.Value = event.Value
	if exporter.WithinClientBounds(&probe) {
		dumpValue(&out, event.Value)
	} else {
		_, _ = out.WriteString(overBoundsDump)
	}

	fmt.Fprintf(&out, " default=%t version=%q source=%q metadata=", event.Default, event.Version, event.Source)
	dumpBounded(&out, event.Metadata)
	_, _ = out.WriteString("}")

	return out.String()
}

func dumpTrackingEvent(event *exporter.TrackingEvent) string {
	var out strings.Builder

	fmt.Fprintf(&out, "tracking{kind=%q contextKind=%q userKey=%q creationDate=%d key=%q context=",
		event.Kind, event.ContextKind, event.UserKey, event.CreationDate, event.Key)
	dumpBounded(&out, event.EvaluationContext)
	_, _ = out.WriteString(" details=")
	dumpBounded(&out, event.TrackingDetails)
	_, _ = out.WriteString("}")

	return out.String()
}

// dumpBounded is [dumpMap] for a member that the bounds of an event apply to.
func dumpBounded(out *strings.Builder, entries map[string]any) {
	var probe exporter.FeatureEvent

	probe.Metadata = entries
	if !exporter.WithinBounds(&probe) {
		_, _ = out.WriteString(overBoundsDump)

		return
	}

	dumpMap(out, entries)
}

// dumpMap writes a map with its keys in order, nil apart from empty.
func dumpMap(out *strings.Builder, entries map[string]any) {
	if entries == nil {
		_, _ = out.WriteString("nilmap")

		return
	}

	keys := slices.Sorted(maps.Keys(entries))

	_, _ = out.WriteString("map{")

	for i, key := range keys {
		if i > 0 {
			_, _ = out.WriteString(" ")
		}

		fmt.Fprintf(out, "%q:", key)
		dumpValue(out, entries[key])
	}

	_, _ = out.WriteString("}")
}

// dumpValue writes a decoded JSON value with its Go type.
func dumpValue(out *strings.Builder, value any) {
	switch typed := value.(type) {
	case nil:
		_, _ = out.WriteString("nil")
	case string:
		fmt.Fprintf(out, "string(%q)", typed)
	case float64:
		_, _ = out.WriteString("float64(" + strconv.FormatFloat(typed, 'g', -1, 64) + ")")

		if math.Signbit(typed) && typed == 0 {
			_, _ = out.WriteString("negzero")
		}
	case bool:
		fmt.Fprintf(out, "bool(%t)", typed)
	case map[string]any:
		dumpMap(out, typed)
	case []any:
		_, _ = out.WriteString("slice[")

		for i, item := range typed {
			if i > 0 {
				_, _ = out.WriteString(" ")
			}

			dumpValue(out, item)
		}

		_, _ = out.WriteString("]")
	default:
		fmt.Fprintf(out, "%T(%v)", typed, typed)
	}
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

		data, err := json.Marshal(results, jsonkit.Indented(" "))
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

// numberBodyOf is a feature event whose value is the number literal, as a caller sends it.
func numberBodyOf(literal string) []byte { return numberBody(literal) }

// TestCollectEvalData_NumberRange gives the collector the numbers around the largest float64 and the spellings that
// are not numbers: it takes or refuses each as the reference does (a number that does not fit a float64 is refused),
// and counts the same events.
func TestCollectEvalData_NumberRange(t *testing.T) {
	t.Parallel()

	// the first integer that does not fit: 2^1024 - 2^970, halfway to the next power of two
	first := new(big.Int).Sub(new(big.Int).Lsh(big.NewInt(1), 1024), new(big.Int).Lsh(big.NewInt(1), 970))
	below := new(big.Int).Sub(first, big.NewInt(1)).String()
	above := new(big.Int).Add(first, big.NewInt(1)).String()
	digits := first.String()

	stopped := "e-" + strings.Repeat("1", 30)

	tests := []struct {
		name    string
		literal string
	}{
		{name: "the first integer that does not fit", literal: digits},
		{name: "one less", literal: below},
		{name: "one more", literal: above},
		{name: "the largest float64", literal: "1.7976931348623157e308"},
		{name: "the first that does not fit, as a float", literal: "1.7976931348623158e308"},
		{name: "just above the first that does not fit", literal: "1.7976931348623159e308"},
		{
			name: "the first, with a long fraction of zeros",
			literal: "1.7976931348623158079372897140530341507993413271003782693617377898044496829276475094664901" +
				"797758720709633028641669288791094655554785194040263065748867150582068190890200070838367627" +
				"385484581771153176447573027006985557136695962284291481986083493647529271907416844436551070" +
				"43427115596996980930428801779041744977920000",
		},
		{name: "a float with the digits of the first, below", literal: "0." + digits[:309] + "e309"},
		{
			name: "a fraction that moves the point",
			literal: "179769313486231580793728971405303415079934132710037826936173778980444968292764750946649017" +
				"977587207096330286416692887910946555547851940402630657488671505820681908902000708383676273" +
				"854845817711531764475730270069855571366959622842914819860834936475292719074168444365510704" +
				"34271155969969809304288017790417449779.2e2",
		},
		{name: "ten to the 308", literal: "1e308"},
		{name: "ten to the 309", literal: "1e309"},
		{name: "a hundred to the 155", literal: "10e308"},
		{name: "a shifted mantissa", literal: "0.001e312"},
		{name: "a shifted mantissa that fits", literal: "0.001e310"},
		{name: "a negative one", literal: "-1e309"},
		{name: "a negative that fits", literal: "-1e308"},
		{name: "a plus sign", literal: "+1e309"},
		{name: "a huge negative exponent", literal: "1e-99999999999999999999"},
		{name: "a huge exponent", literal: "1e99999999999999999999"},
		{name: "a huge exponent of zero", literal: "0e99999999999999999999"},
		{name: "zeros with a huge exponent", literal: "0.000e99999999999999999999"},
		{name: "301 digits", literal: strings.Repeat("9", 301)},
		{name: "310 digits", literal: strings.Repeat("9", 310)},
		{name: "309 nines", literal: strings.Repeat("9", 309)},
		{name: "308 nines", literal: strings.Repeat("9", 308)},
		{name: "a long run of zeros then one", literal: "0." + strings.Repeat("0", 400) + "1"},
		{name: "an integer of zeros", literal: strings.Repeat("0", 400)},
		{
			name:    "a long mantissa with an exponent that does not bring it back",
			literal: strings.Repeat("3", 20000) + "e-1000",
		},
		{
			name:    "a long mantissa with a capped exponent",
			literal: strings.Repeat("3", 20000) + "e-99999999999999999999",
		},
		// the exponent digits 111111...: ParseFloat stops reading at 11111 (the first prefix from 10,000), so these
		// rows pin the limit in one direction only: a limit raised above 11111 makes the exponent -111111 and the
		// second row fit. A lowered limit is held by the older row "a long mantissa with a capped exponent". The
		// first row is a control: it fits under every limit.
		{name: "a stopped exponent, mantissa that fits", literal: strings.Repeat("3", 11000) + stopped},
		{name: "a stopped exponent, mantissa that does not fit", literal: strings.Repeat("3", 12000) + stopped},
		{name: "a long fraction", literal: "1." + strings.Repeat("3", 400)},
		{name: "an exponent without digits", literal: "1e"},
		{name: "an exponent with a sign only", literal: "1e+"},
		{name: "two points", literal: "1.2.3e400"},
		{name: "a point only", literal: ".e400"},
		{name: "a point with an exponent", literal: ".5e400"},
		{name: "a trailing point", literal: "5.e400"},
		{name: "two signs", literal: "--1e400"},
		{name: "a sign in the middle", literal: "1-e400"},
		{name: "a second exponent", literal: "1e4e400"},
		{name: "an exponent with a fraction", literal: "1e4.5"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			body := numberBodyOf(tt.literal)
			want, counted := referenceAnswer(body)

			assert.Equal(t, answerClass(want), answerClass(describeCollect(t, body)), "the answer")
			assert.Equal(t, counted, describeCounters(t, body), "the counters")
		})
	}
}

// caseVariant is the spelling of name that has the letter at index k in lower case when bit k of number is set, the
// first letter being the most significant bit: the variants are in the order of their bytes by their number.
func caseVariant(name string, number int) string {
	out := []byte(name)

	for i := range out {
		upper := number>>(len(name)-1-i)&1 == 0
		if upper {
			out[i] = strings.ToUpper(string(out[i]))[0]
		} else {
			out[i] = strings.ToLower(string(out[i]))[0]
		}
	}

	return string(out)
}

// repeated builds an element, as `{"events":[{"kind":"<kind>"` then the members, then the end, until the body has the
// size.
func repeated(kind string, size int, member func(i int) string) []byte {
	var body bytes.Buffer

	_, _ = body.WriteString(eventsOpen + kind + `"`)

	for i := 0; body.Len() < size; i++ {
		_, _ = body.WriteString(`,` + member(i))
	}

	_, _ = body.WriteString(eventsClose)

	return body.Bytes()
}

// numberBody is a feature event whose value is the number literal.
func numberBody(literal string) []byte {
	return []byte(eventsOpen + `feature","key":"pub","value":` + literal + eventsClose)
}

func nested(open, closer string, depth int, inner string) string {
	return strings.Repeat(open, depth) + inner + strings.Repeat(closer, depth)
}

// hostileShapes are the bodies of the rows that guard the cost of the collector.
func hostileShapes() []hostileShape {
	const trackingDetails = "trackingEventDetails"

	return []hostileShape{
		{name: "deep array around a long string in value", build: func(size int) []byte {
			return []byte(eventsOpen + `feature","key":"pub","value":` +
				nested("[", "]", hostileDepth, `"`+strings.Repeat("x", size-2*hostileDepth-64)+`"`) + eventsClose)
		}},
		{name: "deep object around a long string in metadata", build: func(size int) []byte {
			return []byte(eventsOpen + `feature","key":"pub","metadata":{"a":` +
				nested(`{"a":`, "}", hostileDepth, `"`+strings.Repeat("x", size-6*hostileDepth-64)+`"`) +
				`}` + eventsClose)
		}},
		{name: "deep array around a long string in evaluationContext", build: func(size int) []byte {
			return []byte(eventsOpen + `tracking","evaluationContext":{"a":` +
				nested("[", "]", hostileDepth, `"`+strings.Repeat("x", size-2*hostileDepth-64)+`"`) + `}` + eventsClose)
		}},
		{name: "case variants of trackingEventDetails, descending", build: func(size int) []byte {
			count := size / (len(trackingDetails) + 7)

			return repeated("tracking", size, func(i int) string {
				return `"` + caseVariant(trackingDetails, count-i) + `":{}`
			})
		}},
		{name: "case variants of trackingEventDetails, ascending", build: func(size int) []byte {
			return repeated("tracking", size, func(i int) string {
				return `"` + caseVariant(trackingDetails, i) + `":{}`
			})
		}},
		{name: "case variants of every tracking field, descending", build: func(size int) []byte {
			names := []string{
				kindField, contextKindField, userKeyField, creationDateField, keyField, evaluationContextField,
				trackingDetails,
			}

			return repeated("tracking", size, func(i int) string {
				name := names[i%len(names)]

				return `"` + caseVariant(name, 1<<len(name)-1-i/len(names)%(1<<len(name))) + `":null`
			})
		}},
		{name: "case variants of every feature field", build: func(size int) []byte {
			names := []string{
				contextKindField, userKeyField, creationDateField, "variation", "value", defaultField, "version",
				"source",
			}

			return repeated("feature", size, func(i int) string {
				name := names[i%len(names)]

				return `"` + caseVariant(name, i/len(names)%(1<<len(name))) + `":null`
			})
		}},
		{name: "duplicate kind keys", build: func(size int) []byte {
			return repeated("feature", size, func(int) string { return `"kind":"feature"` })
		}},
		{name: "duplicate trackingEventDetails keys", build: func(size int) []byte {
			return repeated("tracking", size, func(int) string { return `"trackingEventDetails":{"a":1}` })
		}},
		{name: "non-ASCII keys naming a field", build: func(size int) []byte {
			return repeated("feature", size, func(int) string { return `"Key":"x"` })
		}},
		{name: "non-ASCII keys of other words", build: func(size int) []byte {
			return repeated("feature", size, func(int) string { return `"ключ":"x"` })
		}},
		{name: "escaped keys naming a field", build: func(size int) []byte {
			return repeated("feature", size, func(int) string { return `"KEY":1` })
		}},
		{name: "huge metadata", build: func(size int) []byte {
			var body bytes.Buffer

			_, _ = body.WriteString(eventsOpen + `feature","key":"pub","metadata":{"k":0`)

			for i := 1; body.Len() < size; i++ {
				fmt.Fprintf(&body, `,"k%d":%d`, i, i)
			}

			_, _ = body.WriteString(`}` + eventsClose)

			return body.Bytes()
		}},
		{name: "huge evaluationContext", build: func(size int) []byte {
			var body bytes.Buffer

			_, _ = body.WriteString(eventsOpen + `tracking","evaluationContext":{"k":0`)

			for i := 1; body.Len() < size; i++ {
				fmt.Fprintf(&body, `,"k%d":%d`, i, i)
			}

			_, _ = body.WriteString(`}` + eventsClose)

			return body.Bytes()
		}},
		{name: "a huge integer out of the range of a float", build: func(size int) []byte {
			return numberBody(strings.Repeat("9", size-64))
		}},
		{name: "a huge number of zeros before the first digit", build: func(size int) []byte {
			return numberBody("0." + strings.Repeat("0", size-64) + "1")
		}},
		{name: "a huge fraction", build: func(size int) []byte {
			return numberBody("1." + strings.Repeat("7", size-64))
		}},
		{name: "a huge exponent", build: func(size int) []byte {
			return numberBody("1e" + strings.Repeat("9", size-64))
		}},
		{name: "a huge number with a huge exponent", build: func(size int) []byte {
			return numberBody(strings.Repeat("3", size/2-64) + "e-" + strings.Repeat("9", size/2))
		}},
		{name: "an element with unknown fields", build: func(size int) []byte {
			return repeated("feature", size, func(i int) string { return `"u` + strconv.Itoa(i) + `":1` })
		}},
		{name: "many small events", build: func(size int) []byte {
			const event = `{"kind":"feature","key":"pub","userKey":"u","value":true},`

			return []byte(`{"events":[` + strings.Repeat(event, size/len(event)) + `{}]}`)
		}},
	}
}

func (discardSet) CollectEventData(*exporter.FeatureEvent) {}

func (discardSet) CollectTrackingEventData(*exporter.TrackingEvent) {}

// collectHostile is one request of the body to the collector. A body that the collector refuses as undecodable (a
// number that does not fit a float64) is an answer, as an accepted one is: any other error is a failure.
func collectHostile(tb testing.TB, body []byte) {
	tb.Helper()

	ctrl := controller.NewCollectEvalData(publicResolver{set: discardSet{}}, &metric.Metrics{}, hostileMaxEvents)
	input := &controller.CollectEvalDataInput{
		Request: controller.NewRequest("", protocol.MIMEApplicationJSON), RawBody: body,
	}

	_, err := ctrl.Handle(tb.Context(), input)
	if err != nil {
		httpErr, ok := errors.AsType[*helper.HTTPError](err)
		require.True(tb, ok, "the answer is an HTTP error: %v", err)
		require.Equal(tb, http.StatusBadRequest, httpErr.Code)
	}
}

// The answer to every shape is the one of the reference: the status and text, the events and the type of every value.
// A shape that names a feature field in many spellings is not compared: the reference chooses one of them at random.
func TestCollectEvalData_HostileBodies(t *testing.T) {
	t.Parallel()

	const size = mebibyte / 8

	random := map[string]bool{"case variants of every feature field": true}

	for _, shape := range hostileShapes() {
		t.Run(shape.name, func(t *testing.T) {
			t.Parallel()

			body := shape.build(size)
			got := describeCollect(t, body)

			if random[shape.name] {
				assert.NotEmpty(t, got)

				return
			}

			assert.Equal(t, answerClass(referenceCollect(body)), answerClass(got))
		})
	}
}

// BenchmarkCollectEvalData_Hostile is the time and the memory of one request of each shape at 1, 4 and 16 MiB: a row
// that grows more than the size, from 4 to 16 MiB, is a decoder that is not linear.
func BenchmarkCollectEvalData_Hostile(b *testing.B) {
	for _, shape := range hostileShapes() {
		for _, size := range []int{mebibyte, 4 * mebibyte, 16 * mebibyte} {
			b.Run(shape.name+"/"+strconv.Itoa(size/mebibyte)+"MiB", func(b *testing.B) {
				body := shape.build(size)

				b.SetBytes(int64(len(body)))
				b.ReportAllocs()

				for b.Loop() {
					collectHostile(b, body)
				}
			})
		}
	}
}

// Capabilities states that the stub has no optional behaviour, whatever the flag set it wraps has.
func (discardSet) Capabilities() service.FlagSetCapabilities {
	return service.FlagSetCapabilities{}
}
