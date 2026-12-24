package semaphore_test

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	controller "github.com/blackbirdworks/semaphore/internal/relay/handler/semaphore"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
)

// BenchmarkCollectEvalData_Repeats reports what a 4 MiB body of one name written again and again costs: "meta" within
// its bounds and over them, the "metadata" of one event, and "events" with a value nested too deep in each.
func BenchmarkCollectEvalData_Repeats(b *testing.B) {
	const size = 4 << 20

	repeat := func(head, member, tail string) string {
		return head + strings.Repeat(member+",", (size-len(head)-len(tail))/(len(member)+1)) + member + tail
	}
	over := object(exporter.MaxEventMapKeys+1, "1")
	deep := nested("[", "]", exporter.MaxClientValueDepth+1, "1")

	shapes := []struct{ name, body string }{
		{name: "meta_within", body: repeat("{", `"meta":{"a":1}`, `,"events":[]}`)},
		{name: "meta_over", body: repeat(`{"meta":`+over+`,`, `"meta":{}`, `,"events":[]}`)},
		{name: "metadata_within", body: repeat(`{"events":[{`, `"metadata":{"a":1}`, `}]}`)},
		{name: "events_value_over", body: repeat("{", `"events":[{"value":`+deep+`}]`, "}")},
	}

	for _, shape := range shapes {
		b.Run(shape.name, func(b *testing.B) {
			body := []byte(shape.body)
			ctrl := controller.NewCollectEvalData(publicResolver{set: discardSet{}}, &metric.Metrics{}, 20000)

			b.ReportAllocs()
			b.SetBytes(int64(len(body)))

			for b.Loop() {
				_, err := ctrl.Handle(b.Context(), &controller.CollectEvalDataInput{
					Request: controller.NewRequest("", protocol.MIMEApplicationJSON), RawBody: body,
				})
				require.NoError(b, err)
			}
		})
	}
}
