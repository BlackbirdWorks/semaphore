package semaphore_test

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"net/http"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/handler/semaphore"
	"github.com/blackbirdworks/semaphore/internal/relay/helper"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
)

// limitEvent is a feature event of the flag "pub" (a public flag in the rows), and limitPrivate one of a flag that
// is not public.
const (
	limitEvent   = `{"kind":"feature","contextKind":"user","userKey":"u","creationDate":1,"key":"` + publicKey + `"}`
	limitPrivate = `{"kind":"feature","contextKind":"user","userKey":"u","creationDate":1,"key":"private"}`
	// publicKey is the flag of the public flag set of the rows.
	publicKey = "pub"
	// invalidInput is the start of the message of a body that does not decode.
	invalidInput = "collectEvalData: invalid input data"
	// debugPrefix is the start of the whole text of a body that does not decode, before the text of the decoder.
	debugPrefix = "binding the evaluation data: code=400, message=collectEvalData: invalid input data, " +
		"err=code=400, message=Bad Request, err="
	// tooManyPrefix is the start of the message of a request over the limit.
	tooManyPrefix = "collectEvalData: too many events in the request: the limit is "
	// tinyEvents is the number of events of a body made to be much larger than any limit of the rows.
	tinyEvents = 1_000_000
)

// collectLimitRow is a row of [TestCollectEvalData_Handle]: a body, and what the collector does with it.
type collectLimitRow struct {
	name        string
	body        string
	wantMessage string
	// wantDebug is the whole text of the error that the response carries at the debug level, with the text of the
	// decoder (empty: not checked).
	wantDebug string
	// wantResult is what the collector answered and handed to the flag sets of a recorded row, whatever the flag set
	// (see describeCollect).
	wantResult   string
	wantCode     int
	maxEvents    int
	wantIngested int
	wantAccepted int
	wantDropped  int
	public       bool
	// wantSyntactic and wantSemantic say that errors.As finds the error type of the JSON library in the error.
	wantSyntactic, wantSemantic bool
	// wantExact says that wantMessage is the whole message, not its start.
	wantExact bool
	// recorded says that the row is a recorded body: only wantResult is checked.
	recorded bool
}

// requestOf is the body of a request with the events.
func requestOf(events ...string) string {
	return `{"meta":{},"events":[` + strings.Join(events, ",") + `]}`
}

// limitEvents is count copies of limitEvent.
func limitEvents(count int) []string {
	out := make([]string, count)
	for i := range out {
		out[i] = limitEvent
	}

	return out
}

// TestCollectEvalData_Handle checks the limit of events of one request: a request up to the limit is ingested whole,
// a larger one is refused with 413 before any event of it is handed to the flag set, and the refusal stops the
// decoding at the first event past the limit.
func TestCollectEvalData_Handle(t *testing.T) {
	t.Parallel()

	tests := []collectLimitRow{
		{
			name: "exactly the limit is ingested", maxEvents: 3, body: requestOf(limitEvents(3)...),
			wantIngested: 3, wantAccepted: 3,
		},
		{
			name: "one event over the limit is refused", maxEvents: 3, body: requestOf(limitEvents(4)...),
			wantCode: http.StatusRequestEntityTooLarge, wantMessage: tooManyPrefix + "3",
		},
		{
			name: "the default limit takes 20000 events", maxEvents: 0, body: requestOf(limitEvents(20000)...),
			wantIngested: 20000, wantAccepted: 20000,
		},
		{
			name:        "the default limit refuses 20001 events",
			maxEvents:   0,
			body:        requestOf(limitEvents(20001)...),
			wantCode:    http.StatusRequestEntityTooLarge,
			wantMessage: tooManyPrefix + "20000",
		},
		{
			name: "a negative limit is the default", maxEvents: -1, body: requestOf(limitEvents(20001)...),
			wantCode: http.StatusRequestEntityTooLarge, wantMessage: tooManyPrefix + "20000",
		},
		{
			name: "a request without events is accepted", maxEvents: 3, body: requestOf(),
			wantIngested: 0, wantAccepted: 0,
		},
		{
			name: "a million tiny events are refused", maxEvents: 3,
			body:     `{"events":[` + strings.Repeat("{},", tinyEvents-1) + `{}]}`,
			wantCode: http.StatusRequestEntityTooLarge, wantMessage: tooManyPrefix + "3",
		},
		{
			// the element after the limit is a number, which can not be an event: the decoding never reaches it, so the
			// answer is the refusal for the count and not the one for a body that does not decode
			name: "the events past the limit are not decoded", maxEvents: 3,
			body:     requestOf(append(limitEvents(3), "5")...),
			wantCode: http.StatusRequestEntityTooLarge, wantMessage: tooManyPrefix + "3",
		},
		{
			name: "an event that does not decode inside the limit is a bad request", maxEvents: 3,
			body:     requestOf(limitEvent, "5"),
			wantCode: http.StatusBadRequest, wantMessage: invalidInput,
		},
		{
			// the counter reads the bytes: brackets, braces, commas and escaped quotes inside strings, and arrays inside
			// an event, are not elements
			name: "strings and nested values do not count as events", maxEvents: 2,
			body: requestOf(
				`{"kind":"feature","key":"`+publicKey+`","userKey":"a,]}\"[","value":[1,[2,3],{"x":[4,5]}]}`,
				`{"kind":"feature","key":"`+publicKey+`","userKey":"[,","value":"\\"}`,
			),
			wantIngested: 2, wantAccepted: 2,
		},
		{
			name: "the key of the events in another case is refused over the limit", maxEvents: 2,
			body:     `{"EVENTS":[` + strings.Join(limitEvents(3), ",") + `]}`,
			wantCode: http.StatusRequestEntityTooLarge, wantMessage: tooManyPrefix + "2",
		},
		{
			name: "events that are null are a bad request", maxEvents: 3, body: `{"events":null}`,
			wantCode: http.StatusBadRequest, wantMessage: invalidInput,
		},
		{
			name: "events that are not an array are a bad request", maxEvents: 3, body: `{"events":5}`,
			wantCode: http.StatusBadRequest, wantMessage: invalidInput,
		},
		{
			name: "the refusal holds no decoder text: a number as an event", maxEvents: 3, body: `{"events":[1]}`,
			wantCode: http.StatusBadRequest, wantExact: true,
			wantMessage: invalidInput,
		},
		{
			name: "the refusal holds no decoder text: a string as an event", maxEvents: 3, body: `{"events":["a"]}`,
			wantCode: http.StatusBadRequest, wantExact: true,
			wantMessage: invalidInput,
		},
		{
			name: "the refusal holds no decoder text: an array as an event", maxEvents: 3, body: `{"events":[[1]]}`,
			wantCode: http.StatusBadRequest, wantExact: true,
			wantMessage: invalidInput,
		},
		{
			name:        "the refusal holds no decoder text: a bool as the second event",
			maxEvents:   3,
			body:        `{"events":[{"a":1},true]}`,
			wantCode:    http.StatusBadRequest,
			wantExact:   true,
			wantMessage: invalidInput,
		},
		{
			name:        "the refusal holds no decoder text: a number as the events",
			maxEvents:   3,
			body:        `{"events":5}`,
			wantCode:    http.StatusBadRequest,
			wantExact:   true,
			wantMessage: invalidInput,
		},
		{
			name:        "the refusal holds no decoder text: a string as the events",
			maxEvents:   3,
			body:        `{"events":"x"}`,
			wantCode:    http.StatusBadRequest,
			wantExact:   true,
			wantMessage: invalidInput,
		},
		{
			name:        "the refusal holds no decoder text: an object as the events",
			maxEvents:   3,
			body:        `{"events":{}}`,
			wantCode:    http.StatusBadRequest,
			wantExact:   true,
			wantMessage: invalidInput,
		},
		{
			name:        "the refusal holds no decoder text: a number as the meta",
			maxEvents:   3,
			body:        `{"meta":5,"events":[]}`,
			wantCode:    http.StatusBadRequest,
			wantExact:   true,
			wantMessage: invalidInput,
		},
		{
			// the decoder words a fault of the text itself, with its place: a wrapper of the callback error would put
			// "cannot unmarshal into Go ..." before that text
			name:        "a syntax fault in the events array keeps the text of the decoder",
			maxEvents:   3,
			body:        `{"events":[}`,
			wantCode:    http.StatusBadRequest,
			wantExact:   true,
			wantMessage: invalidInput,
			wantDebug: debugPrefix +
				`jsontext: invalid character '}' at start of value within "/events/0" after offset 11`,
			wantSyntactic: true,
		},
		{
			name:      "a syntax fault in an event keeps the text of the decoder",
			maxEvents: 3, body: `{"events":[{"kind":}]}`, wantCode: http.StatusBadRequest, wantExact: true,
			wantMessage: invalidInput, wantDebug: debugPrefix +
				`jsontext: missing value after object name within "/events/0/kind" after offset 19`,
		},
		{
			name:      "a syntax fault in the value of an event keeps the text of the decoder",
			maxEvents: 3, body: `{"events":[{"kind":"feature","value":tru}]}`, wantCode: http.StatusBadRequest,
			wantExact: true, wantMessage: invalidInput, wantDebug: debugPrefix +
				`jsontext: invalid character '}' in literal true (expecting 'e') within "/events/0/value" after offset 40`,
		},
		{
			// the refusal of an element names the element and keeps the wording of the library
			name:      "a number as an event names the event and the type",
			maxEvents: 3, wantSemantic: true, body: `{"events":[5]}`, wantCode: http.StatusBadRequest, wantExact: true,
			wantMessage: invalidInput, wantDebug: debugPrefix +
				`json: cannot unmarshal into Go semaphore.Events within "/events": event 0: ` +
				`json: cannot unmarshal JSON number into Go semaphore.eventObject within "/events/0"`,
		},
		{
			name:      "a number out of range in an event names the event and the type",
			maxEvents: 3, wantSemantic: true, body: `{"events":[{"value":{"a":1e999}}]}`,
			wantCode: http.StatusBadRequest, wantExact: true,
			wantMessage: invalidInput, wantDebug: debugPrefix +
				`json: cannot unmarshal into Go semaphore.Events within "/events/0/value": event 0: ` +
				`json: cannot unmarshal JSON number 1e999 into Go float64 within "/events/0/value/a": value out of range`,
		},
		{
			name: "the public flag set takes the limit", maxEvents: 3, public: true,
			body:         requestOf(limitEvent, limitPrivate, limitPrivate),
			wantIngested: 1, wantAccepted: 1, wantDropped: 2,
		},
		{
			name: "the public flag set refuses a request over the limit", maxEvents: 3, public: true,
			body:     requestOf(limitEvents(4)...),
			wantCode: http.StatusRequestEntityTooLarge, wantMessage: tooManyPrefix + "3",
		},
	}

	recorded := recordedCollectRows(t)
	recordedRows := make([]collectLimitRow, 0, len(recorded))

	for _, row := range recorded {
		recordedRows = append(recordedRows, collectLimitRow{
			name: "recorded: " + row.name, body: string(row.body), recorded: true, wantResult: row.wantResult,
		})
	}

	tests = slices.Concat(tests, recordedRows)

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			if tt.recorded {
				assert.Equal(t, tt.wantResult, describeCollect(t, []byte(tt.body)))

				return
			}

			set := &publicFlagSet{flags: map[string]struct{}{publicKey: {}}, public: tt.public}
			ctrl := semaphore.NewCollectEvalData(publicResolver{set: set}, &metric.Metrics{}, tt.maxEvents)

			out, err := ctrl.Handle(t.Context(), &semaphore.CollectEvalDataInput{
				Request: semaphore.NewRequest("", protocol.MIMEApplicationJSON), RawBody: []byte(tt.body),
			})

			assert.Equal(t, tt.wantAccepted, set.accepted, "events handed to the flag set")
			assert.Equal(t, tt.wantDropped, set.dropped, "events dropped as not public")

			if tt.wantCode != 0 {
				var httpErr *helper.HTTPError

				require.ErrorAs(t, err, &httpErr)
				assert.Equal(t, tt.wantCode, httpErr.Code)

				assertCollectRefusal(t, &tt, err, httpErr.Message)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.wantIngested, out.Body.IngestedContentCount)
		})
	}
}

// assertCollectRefusal checks the message of a refusal of the collector, the text it carries at the debug level, and
// the error types of the JSON library that the lookup of an error by type finds in it.
func assertCollectRefusal(t *testing.T, tt *collectLimitRow, err error, httpMessage string) {
	t.Helper()

	// encoding/json/v2 words an error with "cannot" or "unable to", chosen at random for each process
	message := strings.ReplaceAll(httpMessage, "json: unable to ", "json: cannot ")

	if tt.wantExact {
		assert.Equal(t, tt.wantMessage, message)
	} else {
		assert.True(t, strings.HasPrefix(message, tt.wantMessage), message)
	}

	var syntactic *jsontext.SyntacticError

	if tt.wantSyntactic {
		require.ErrorAs(t, err, &syntactic)
	}

	var semantic *json.SemanticError

	if tt.wantSemantic {
		require.ErrorAs(t, err, &semantic)
	}

	if tt.wantDebug != "" {
		debug := strings.ReplaceAll(helper.ErrorText(err, true), "json: unable to ", "json: cannot ")
		assert.Equal(t, tt.wantDebug, debug)
	}
}

// valueEvents is count feature events with a creation date in milliseconds and a string value.
func valueEvents(count int) []string {
	out := make([]string, count)
	for i := range out {
		out[i] = `{"kind":"feature","contextKind":"user","userKey":"u","creationDate":1700000000000,"key":"` +
			publicKey + `","variation":"on","value":"blue","default":false}`
	}

	return out
}

// BenchmarkCollectEvalData_Handle measures the allocations of one request: a normal batch, and the refusal of a
// request of many events, which must not allocate more than the refusal of one event over the limit.
func BenchmarkCollectEvalData_Handle(b *testing.B) {
	benches := []struct {
		name string
		body string
	}{
		{name: "batch of 100", body: requestOf(limitEvents(100)...)},
		{name: "batch of 100 with millisecond dates and values", body: requestOf(valueEvents(100)...)},
		{name: "batch of 10000", body: requestOf(limitEvents(10000)...)},
		{name: "refused, one over", body: requestOf(limitEvents(10001)...)},
		{name: "refused, a million tiny events", body: `{"events":[` + strings.Repeat("{},", tinyEvents-1) + `{}]}`},
	}

	for _, bench := range benches {
		b.Run(bench.name, func(b *testing.B) {
			set := &publicFlagSet{flags: map[string]struct{}{publicKey: {}}}
			ctrl := semaphore.NewCollectEvalData(publicResolver{set: set}, &metric.Metrics{}, 10000)
			input := &semaphore.CollectEvalDataInput{
				Request: semaphore.NewRequest("", protocol.MIMEApplicationJSON), RawBody: []byte(bench.body),
			}

			b.ReportAllocs()

			for b.Loop() {
				//nolint:errcheck // benchmark measures steady-state call
				_, _ = ctrl.Handle(b.Context(), input)
			}
		})
	}
}
