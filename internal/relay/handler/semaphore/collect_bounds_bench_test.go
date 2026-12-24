package semaphore_test

import (
	"runtime"
	"runtime/debug"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	controller "github.com/blackbirdworks/semaphore/internal/relay/handler/semaphore"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
)

// heapSet records the live heap while the first event of a request is handed over, when the request is decoded whole.
type heapSet struct {
	discardSet

	live uint64
	seen bool
}

func (s *heapSet) Capabilities() service.FlagSetCapabilities {
	return service.FlagSetCapabilities{Events: s}
}

func (s *heapSet) AcceptEventData(event *exporter.FeatureEvent) bool {
	if !s.seen {
		var stats runtime.MemStats

		debug.FreeOSMemory()
		runtime.ReadMemStats(&stats)
		s.live, s.seen = stats.HeapAlloc, true
	}

	return exporter.WithinClientBounds(event)
}

func (*heapSet) AcceptTrackingEventData(*exporter.TrackingEvent) bool { return true }

// BenchmarkCollectEvalData_Shapes reports what the worst shapes of a 4 MiB body cost: many empty objects. Over the
// bounds of an event they are in one list in "value"; within the bounds they are spread over events whose metadata
// holds 64 lists of 64, or maps of one entry. live-B/body-B is the heap held, per byte of body, once the request is
// decoded.
func BenchmarkCollectEvalData_Shapes(b *testing.B) {
	const size = 4 << 20

	list := "[" + strings.Repeat("{},", exporter.MaxEventMapKeys-1) + "{}]"
	within := `{"kind":"feature","key":"f","metadata":` + object(exporter.MaxEventMapKeys, list) + `}`

	// maps of one entry, as deep as an event may hold them: the most maps per byte of body
	maps := "[" + strings.Repeat(`{"":1},`, exporter.MaxEventMapKeys-1) + `{"":1}]`
	nestedMaps := `{"kind":"feature","key":"f","metadata":` + object(exporter.MaxEventMapKeys, `{"":{}}`) + `}`
	lists := `{"kind":"feature","key":"f","metadata":` + object(exporter.MaxEventMapKeys, maps) + `}`

	shapes := []struct{ name, body string }{
		{
			name: "over_bounds",
			body: `{"events":[{"kind":"feature","key":"f","value":[` + strings.Repeat("{},", size/3) + `{}]}]}`,
		},
		{name: "within_bounds", body: `{"events":[` + strings.Repeat(within+",", size/len(within)) + within + `]}`},
		{
			name: "within_bounds_nested_maps",
			body: `{"events":[` + strings.Repeat(nestedMaps+",", size/len(nestedMaps)) + nestedMaps + `]}`,
		},
		{
			name: "within_bounds_lists_of_maps",
			body: `{"events":[` + strings.Repeat(lists+",", size/len(lists)) + lists + `]}`,
		},
	}

	for _, shape := range shapes {
		b.Run(shape.name, func(b *testing.B) {
			body := []byte(shape.body)
			set := &heapSet{}
			ctrl := controller.NewCollectEvalData(publicResolver{set: set}, &metric.Metrics{}, 20000)

			var held float64

			b.ReportAllocs()
			b.SetBytes(int64(len(body)))

			for b.Loop() {
				var stats runtime.MemStats

				b.StopTimer()
				debug.FreeOSMemory()
				runtime.ReadMemStats(&stats)

				set.seen = false

				b.StartTimer()

				_, err := ctrl.Handle(b.Context(), &controller.CollectEvalDataInput{
					Request: controller.NewRequest("", protocol.MIMEApplicationJSON), RawBody: body,
				})
				require.NoError(b, err)

				held = max(held, float64(set.live)-float64(stats.HeapAlloc))
			}

			b.ReportMetric(held/float64(len(body)), "live-B/body-B")
		})
	}
}
