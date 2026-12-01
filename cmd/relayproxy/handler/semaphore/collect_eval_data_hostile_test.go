package semaphore_test

import (
	"errors"
	"net/http"
	"runtime"
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	controller "github.com/blackbirdworks/semaphore/cmd/relayproxy/handler/semaphore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/helper"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/metric"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/service"
	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/internal/protocol"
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
	// linearityFactor is how much more memory 4 times the body may allocate: 4 times, and the room that the
	// doubling of a slice or a map takes (the owner's rule: about 10% is fine).
	// referenceFactor is how much more than the reference the collector may allocate on the same body.
	linearityFactor = 4.4
	// referenceFactor is how much more than the old reading the collector may allocate on one body.
	referenceFactor = 1.1
	// measurements is the number of times a body is run to measure it: the least is the figure.
	measurements = 2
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

// allocatedBytes is the least number of bytes that run allocates in measurements runs, from the count of the runtime.
func allocatedBytes(run func()) uint64 {
	var least uint64

	for i := range measurements {
		runtime.GC()

		var before, after runtime.MemStats

		runtime.ReadMemStats(&before)
		run()
		runtime.ReadMemStats(&after)

		if used := after.TotalAlloc - before.TotalAlloc; i == 0 || used < least {
			least = used
		}
	}

	return least
}

// The collector allocates in proportion to the body and no more than the old reading did: 4 times the body allocates
// at most 4.4 times the bytes (a decoder that read each byte once per level of nesting, or kept every repeated key,
// would not), and on every row it allocates at most 110% of what the reference does. The counts of the runtime are
// exact, so the rows need no clock. The rows run one after the other: the count is of the whole process.
//
//nolint:paralleltest // the count of allocations is of the whole process: a parallel test would add to it
func TestCollectEvalData_HostileBodies_AllocationsBudget(t *testing.T) {
	for _, shape := range hostileShapes() {
		t.Run(shape.name, func(t *testing.T) {
			small, large := shape.build(mebibyte/2), shape.build(2*mebibyte)

			// the least of the runs is the figure, so what a run fills once (pools, caches of the runtime) is not in it
			gotSmall := allocatedBytes(func() { collectHostile(t, small) })
			gotLarge := allocatedBytes(func() { collectHostile(t, large) })
			wantSmall := allocatedBytes(func() { referenceIngest(small) })
			wantLarge := allocatedBytes(func() { referenceIngest(large) })

			t.Logf("512 KiB: %d bytes (reference %d), 2 MiB: %d bytes (reference %d)",
				gotSmall, wantSmall, gotLarge, wantLarge)

			assert.LessOrEqual(t, float64(gotSmall), referenceFactor*float64(wantSmall),
				"512 KiB: more than the reference")
			assert.LessOrEqual(t, float64(gotLarge), referenceFactor*float64(wantLarge),
				"2 MiB: more than the reference")
			assert.LessOrEqual(t, float64(gotLarge), linearityFactor*float64(max(gotSmall, 1)),
				"4 times the body, more than 4.4 times the bytes")
		})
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
