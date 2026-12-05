package corehttp_test

import (
	"net/http"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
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

// BenchmarkReloadManySets is a reload that changes the bytes of the flag file, not one flag, for a relay of 1000 flag
// sets of 10 flags each: every flag set gets a new view, and the series of each must be found again by its name.
func BenchmarkReloadManySets(b *testing.B) {
	const sets = 1000

	rig := newV2With(b, &v2Options{flags: loadtest.ManyFlagsYAML(10), bulkNames: true})

	for i := range sets {
		rig.sets = append(rig.sets, flagspec.FlagSet{
			Name: "set-" + strconv.Itoa(i), Sources: []string{flagsObject}, APIKeys: []string{"key-" + strconv.Itoa(i)},
		})
	}

	rig.publish(b)
	rig.poll(b)

	b.ReportAllocs()

	for i := 0; b.Loop(); i++ {
		b.StopTimer()

		rig.flags[flagsObject] = []byte(loadtest.ManyFlagsYAML(10) + "# revision " + strconv.Itoa(i) + "\n")
		rig.publish(b)

		b.StartTimer()

		rig.poll(b)
	}
}
