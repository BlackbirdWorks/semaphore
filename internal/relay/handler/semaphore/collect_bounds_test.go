package semaphore_test

import (
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	controller "github.com/blackbirdworks/semaphore/internal/relay/handler/semaphore"
	"github.com/blackbirdworks/semaphore/internal/relay/helper"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
)

// boundedSet refuses an event over the bounds, as the event queue does, and records what it was handed: the number of
// entries of its maps and the length of its value.
type boundedSet struct {
	discardSet

	handed []string
}

// panicSet panics when it is handed an event.
type panicSet struct{ discardSet }

func (s *boundedSet) Capabilities() service.FlagSetCapabilities {
	return service.FlagSetCapabilities{Events: s}
}

func (s *boundedSet) AcceptEventData(event *exporter.FeatureEvent) bool {
	text := ""
	if value, ok := event.Value.(map[string]any); ok {
		text = " value=" + strconv.Itoa(len(value))
	}

	s.handed = append(s.handed, "metadata="+strconv.Itoa(len(event.Metadata))+text)

	return exporter.WithinClientBounds(event)
}

func (s *boundedSet) AcceptTrackingEventData(event *exporter.TrackingEvent) bool {
	s.handed = append(s.handed, fmt.Sprintf(
		"context=%d details=%d", len(event.EvaluationContext), len(event.TrackingDetails)))

	return exporter.WithinClientBounds(event)
}

func (s panicSet) Capabilities() service.FlagSetCapabilities {
	return service.FlagSetCapabilities{Events: s}
}

func (panicSet) AcceptEventData(*exporter.FeatureEvent) bool { panic("handover") }

func (panicSet) AcceptTrackingEventData(*exporter.TrackingEvent) bool { return true }

// object is a JSON object of count members with the value.
func object(count int, value string) string {
	out := make([]string, count)
	for i := range out {
		out[i] = `"k` + strconv.Itoa(i) + `":` + value
	}

	return "{" + strings.Join(out, ",") + "}"
}

// sameMember is count times the same member.
func sameMember(count int, member string) string {
	return strings.Repeat(member+",", count-1) + member
}

// listOf is a JSON list of count times the value.
func listOf(count int, value string) string {
	return "[" + strings.Repeat(value+",", count-1) + value + "]"
}

func quoted(length int) string { return `"` + strings.Repeat("x", length) + `"` }

func feature(members string) string { return `{"kind":"feature","key":"f",` + members + `}` }

func tracked(members string) string { return `{"kind":"tracking","key":"f",` + members + `}` }

// Each bound of an event is applied while the request is decoded: a member at its bound is handed over whole, one over
// it is not built and the event is not ingested.
func TestCollectEvalData_Handle_Bounds(t *testing.T) {
	t.Parallel()

	const (
		keys = exporter.MaxEventMapKeys
		text = exporter.MaxEventStringBytes
		// a value of one member "k" counts 16 bytes, the name and the string
		valueString = exporter.MaxClientValueBytes - 16 - 1
		handedOne   = "metadata=1"
		handedNone  = "metadata=0"
		handedTwo   = "metadata=2"
	)

	tests := []struct {
		name         string
		meta         string
		event        string
		wantHanded   []string
		wantIngested int
		wantCode     int
	}{
		{
			name: "metadata at the entries", event: feature(`"metadata":` + object(keys, "1")),
			wantIngested: 1, wantHanded: []string{"metadata=64"},
		},
		{
			name: "metadata over the entries", event: feature(`"metadata":` + object(keys+1, "1")),
			wantHanded: []string{handedOne},
		},
		{
			name: "string at the length", event: feature(`"metadata":{"a":` + quoted(text) + `}`),
			wantIngested: 1, wantHanded: []string{handedOne},
		},
		{
			name: "escaped string at the length", wantIngested: 1, wantHanded: []string{handedOne},
			event: feature(`"metadata":{"a":"` + strings.Repeat(`\u0041`, text) + `"}`),
		},
		{
			name: "string over the length", event: feature(`"metadata":{"a":` + quoted(text+1) + `,"b":1}`),
			wantHanded: []string{handedOne},
		},
		{
			name: "name over the length", event: feature(`"metadata":{` + quoted(text+1) + `:1,"b":1}`),
			wantHanded: []string{handedOne},
		},
		{
			name: "nesting at the depth", event: feature(`"metadata":{"a":{"b":[1]},"c":1}`),
			wantIngested: 1, wantHanded: []string{handedTwo},
		},
		{
			name: "nesting over the depth", event: feature(`"metadata":{"a":{"b":{"c":{}}},"d":1}`),
			wantHanded: []string{handedOne},
		},
		{
			name:       "list over the entries",
			event:      feature(`"metadata":{"a":[` + strings.Repeat("1,", keys) + `1],"b":1}`),
			wantHanded: []string{handedOne},
		},
		{
			name: "evaluation context over", event: tracked(`"evaluationContext":` + object(keys+1, "{}")),
			wantHanded: []string{"context=1 details=0"},
		},
		{
			name: "tracking details over", event: tracked(`"trackingEventDetails":` + object(keys+1, "{}")),
			wantHanded: []string{"context=0 details=1"},
		},
		{
			name: "value at the size", event: feature(`"value":{"k":` + quoted(valueString) + `}`),
			wantIngested: 1, wantHanded: []string{"metadata=0 value=1"},
		},
		{
			name: "multilingual value", wantIngested: 1, wantHanded: []string{handedNone},
			event: feature(`"value":` + listOf(80, `"`+strings.Repeat("\u6f22", 170)+`"`)),
		},
		{
			name: "multilingual value escaped", wantIngested: 1, wantHanded: []string{handedNone},
			event: feature(`"value":` + listOf(80, `"`+strings.Repeat(`\u6f22`, 170)+`"`)),
		},
		{
			name: "escaped value at the size", wantIngested: 1, wantHanded: []string{"metadata=0 value=1"},
			event: feature(`"value":{"\u006b":"` + strings.Repeat(`\u0041`, valueString) + `"}`),
		},
		{
			name: "escaped value over the size", wantHanded: []string{handedNone},
			event: feature(`"value":{"k":"` + strings.Repeat(`\u0041`, valueString+1) + `"}`),
		},
		{
			name: "value over the size", event: feature(`"value":{"k":` + quoted(valueString+1) + `}`),
			wantHanded: []string{handedNone},
		},
		{
			name: "value over the size in many containers", event: feature(`"value":` + object(5000, "{}")),
			wantHanded: []string{handedNone},
		},
		{
			name: "value at the depth", wantIngested: 1, wantHanded: []string{handedNone},
			event: feature(`"value":` + nested("[", "]", exporter.MaxClientValueDepth, "1")),
		},
		{
			name: "value over the depth", wantHanded: []string{handedNone},
			event: feature(`"value":` + nested("[", "]", exporter.MaxClientValueDepth+1, "1")),
		},
		{
			name: "meta over the entries refuses the feature events", meta: object(keys+1, "1"),
			event: feature(`"metadata":{}`), wantHanded: []string{handedOne},
		},
		{
			name: "meta over the entries keeps the tracking events", meta: object(keys+1, "1"),
			event: tracked(`"evaluationContext":{}`), wantIngested: 1, wantHanded: []string{"context=0 details=0"},
		},
		{
			name: "meta replaces metadata over the bounds", meta: `{"a":1}`,
			event: feature(`"metadata":` + object(keys+1, "1")), wantIngested: 1, wantHanded: []string{handedOne},
		},
		{
			name: "a later member replaces one over the bounds", wantIngested: 1, wantHanded: []string{handedNone},
			event: feature(`"metadata":` + object(keys+1, "1") + `,"metadata":{}`),
		},
		{
			name: "meta written again is merged", meta: `{"a":1},"meta":{"b":2,"a":3}`,
			event: feature(`"metadata":{}`), wantIngested: 1, wantHanded: []string{handedTwo},
		},
		{
			name: "meta written again after over the bounds stays over", meta: object(keys+1, "1") + `,"meta":{}`,
			event: feature(`"metadata":{}`), wantHanded: []string{handedOne},
		},
		{
			name: "meta null after over the bounds starts again", meta: object(keys+1, "1") + `,"meta":null`,
			event: feature(`"metadata":{"a":1,"b":2}`), wantIngested: 1, wantHanded: []string{handedTwo},
		},
		{
			name: "metadata written again, the last one wins", wantIngested: 1, wantHanded: []string{handedTwo},
			event: feature(`"metadata":{"a":1},"metadata":{"b":1,"c":1}`),
		},
		{
			name:  "a name repeated in metadata counts each time",
			event: feature(`"metadata":{` + sameMember(keys+1, `"a":1`) + `}`), wantHanded: []string{handedOne},
		},
		{
			name:  "a name repeated in a value is sized each time",
			event: feature(`"value":{` + sameMember(5000, `"a":1`) + `}`), wantHanded: []string{handedNone},
		},
		{
			name: "a name repeated in meta counts each time", meta: "{" + sameMember(keys+1, `"a":1`) + "}",
			event: feature(`"metadata":{}`), wantHanded: []string{handedOne},
		},
		{
			name: "meta over the bounds stays over though written again shorter", meta: `{"a":` + quoted(text+1) +
				`},"meta":{"a":1}`, event: feature(`"metadata":{}`), wantHanded: []string{handedOne},
		},
		{
			name: "a number out of range in a meta after one over the bounds", wantCode: http.StatusBadRequest,
			meta: object(keys+1, "1") + `,"meta":{"a":1e999}`, event: feature(`"metadata":{}`),
		},
		{
			name: "a number out of range in a member over the bounds", wantCode: http.StatusBadRequest,
			event: feature(`"metadata":{"a":` + quoted(text+1) + `,"b":1e999}`),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			body := `{"events":[` + tt.event + `]}`
			if tt.meta != "" {
				body = `{"meta":` + tt.meta + `,` + body[1:]
			}

			set := &boundedSet{}
			ctrl := controller.NewCollectEvalData(publicResolver{set: set}, &metric.Metrics{}, 1)

			out, err := ctrl.Handle(t.Context(), &controller.CollectEvalDataInput{
				Request: controller.NewRequest("", protocol.MIMEApplicationJSON), RawBody: []byte(body),
			})

			assert.Equal(t, tt.wantHanded, set.handed)

			if tt.wantCode != 0 {
				httpErr, ok := errors.AsType[*helper.HTTPError](err)
				require.True(t, ok)
				assert.Equal(t, tt.wantCode, httpErr.Code)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.wantIngested, out.Body.IngestedContentCount)
		})
	}
}

// A request gives its share of the bytes in flight back however it ends: with a bound that no second request fits in,
// the next one is still served.
func TestCollectEvalData_Handle_InFlightGivenBack(t *testing.T) {
	t.Parallel()

	const invalidData = "collectEvalData: invalid input data"

	tests := []struct {
		name      string
		body      string
		wantErr   string
		wantPanic bool
	}{
		{name: "served", body: `{"events":[]}`},
		{name: "refused body", body: `{"events":[`, wantErr: invalidData},
		{name: "no events", body: `{}`, wantErr: invalidData},
		{name: "panic in the handover", body: `{"events":[{"kind":"feature","key":"panic"}]}`, wantPanic: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctrl := controller.NewCollectEvalData(publicResolver{set: panicSet{}}, &metric.Metrics{}, 1).
				WithMaxInFlightBytes(1)
			handle := func(body string) error {
				_, err := ctrl.Handle(t.Context(), &controller.CollectEvalDataInput{
					Request: controller.NewRequest("", protocol.MIMEApplicationJSON), RawBody: []byte(body),
				})
				if err != nil {
					return fmt.Errorf("handling: %w", err)
				}

				return nil
			}

			switch {
			case tt.wantPanic:
				require.Panics(t, func() { require.NoError(t, handle(tt.body)) })
			case tt.wantErr != "":
				require.ErrorContains(t, handle(tt.body), tt.wantErr)
			default:
				require.NoError(t, handle(tt.body))
			}

			require.NoError(t, handle(`{"events":[]}`))
		})
	}
}
