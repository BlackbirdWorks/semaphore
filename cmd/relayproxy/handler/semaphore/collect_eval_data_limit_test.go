package semaphore_test

import (
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	controller "github.com/blackbirdworks/semaphore/cmd/relayproxy/handler/semaphore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/helper"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/metric"
	"github.com/blackbirdworks/semaphore/internal/protocol"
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
	// tooManyPrefix is the start of the message of a request over the limit.
	tooManyPrefix = "collectEvalData: too many events in the request: the limit is "
	// tinyEvents is the number of events of a body made to be much larger than any limit of the rows.
	tinyEvents = 1_000_000
)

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

	tests := []struct {
		name         string
		body         string
		wantMessage  string
		wantCode     int
		maxEvents    int
		wantIngested int
		wantAccepted int
		wantDropped  int
		public       bool
	}{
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

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			set := &publicFlagSet{flags: map[string]struct{}{publicKey: {}}, public: tt.public}
			ctrl := controller.NewCollectEvalData(publicResolver{set: set}, &metric.Metrics{}, tt.maxEvents)

			out, err := ctrl.Handle(t.Context(), &controller.CollectEvalDataInput{
				Request: controller.NewRequest("", protocol.MIMEApplicationJSON), RawBody: []byte(tt.body),
			})

			assert.Equal(t, tt.wantAccepted, set.accepted, "events handed to the flag set")
			assert.Equal(t, tt.wantDropped, set.dropped, "events dropped as not public")

			if tt.wantCode != 0 {
				var httpErr *helper.HTTPError

				require.ErrorAs(t, err, &httpErr)
				assert.Equal(t, tt.wantCode, httpErr.Code)
				assert.True(t, strings.HasPrefix(httpErr.Message, tt.wantMessage), httpErr.Message)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.wantIngested, out.Body.IngestedContentCount)
		})
	}
}

// BenchmarkCollectEvalData_Handle measures the allocations of one request: a normal batch, and the refusal of a
// request of many events, which must not allocate more than the refusal of one event over the limit.
func BenchmarkCollectEvalData_Handle(b *testing.B) {
	benches := []struct {
		name string
		body string
	}{
		{name: "batch of 100", body: requestOf(limitEvents(100)...)},
		{name: "batch of 10000", body: requestOf(limitEvents(10000)...)},
		{name: "refused, one over", body: requestOf(limitEvents(101)...)},
		{name: "refused, a million tiny events", body: `{"events":[` + strings.Repeat("{},", tinyEvents-1) + `{}]}`},
	}

	for _, bench := range benches {
		b.Run(bench.name, func(b *testing.B) {
			set := &publicFlagSet{flags: map[string]struct{}{publicKey: {}}}
			ctrl := controller.NewCollectEvalData(publicResolver{set: set}, &metric.Metrics{}, 10000)
			input := &controller.CollectEvalDataInput{
				Request: controller.NewRequest("", protocol.MIMEApplicationJSON), RawBody: []byte(bench.body),
			}

			b.ReportAllocs()

			for b.Loop() {
				_, _ = ctrl.Handle(b.Context(), input)
			}
		})
	}
}
