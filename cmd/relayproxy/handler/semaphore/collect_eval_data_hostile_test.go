package semaphore_test

import (
	"errors"
	"net/http"
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	controller "github.com/blackbirdworks/semaphore/cmd/relayproxy/handler/semaphore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/helper"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/metric"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/service"
	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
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

// discardSet is a flag set that takes every event and keeps none.
type discardSet struct{ service.FlagSet }

func (discardSet) CollectEventData(*exporter.FeatureEvent)          {}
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

	const size = mebibyte / 4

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

			assert.Equal(t, referenceCollect(body), got)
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
