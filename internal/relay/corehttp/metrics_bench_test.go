package corehttp_test

import (
	"net/http"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/loadtest"
)

// BenchmarkBulkEvaluateFlagNames is a bulk evaluation through the whole handler chain with the metric of the bulk
// evaluations counted by flag name (the flag name series on) and without it, on a flag set of 100 and 1000 flags.
// The cost of the flag name series is what the two rows differ by.
func BenchmarkBulkEvaluateFlagNames(b *testing.B) {
	for _, flags := range []int{100, 1000} {
		for _, names := range []bool{false, true} {
			b.Run("flags="+strconv.Itoa(flags)+"/flagNames="+strconv.FormatBool(names), func(b *testing.B) {
				rig := newV2With(b, &v2Options{flags: loadtest.ManyFlagsYAML(flags), bulkNames: names})
				lean := newLeanRequest(b, http.MethodPost, pathBulk, benchBulkBody, "")

				// the first request makes the series of the flags that it counts: not part of the measured loop
				require.Equal(b, http.StatusOK, lean.serve(rig.handler))

				b.ReportAllocs()
				b.ResetTimer()

				var status int

				for b.Loop() {
					status = lean.serve(rig.handler)
				}

				require.Equal(b, http.StatusOK, status)
			})
		}
	}
}
