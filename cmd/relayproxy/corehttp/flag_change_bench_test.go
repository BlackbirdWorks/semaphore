package corehttp_test

import (
	"encoding/json"
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/corehttp"
	controller "github.com/blackbirdworks/semaphore/cmd/relayproxy/handler/semaphore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/metric"
	"github.com/blackbirdworks/semaphore/internal/loadtest"
)

// newFlagChangeRoute is the flag change handler of a flag set of many flags, on the core of the relay.
func newFlagChangeRoute(tb testing.TB, flags int) (*controller.FlagChangeAPICtrl, *controller.FlagChangeInput) {
	tb.Helper()

	rig := newV2With(tb, &v2Options{flags: loadtest.ManyFlagsYAML(flags)})
	ctrl := controller.NewAPIFlagChange(corehttp.NewAdapter(rig.core), &metric.Metrics{})
	input := &controller.FlagChangeInput{Request: controller.NewRequest(tenantKey, "")}

	// the first request computes the hashes of the generation
	out, err := ctrl.Handle(tb.Context(), input)
	require.NoError(tb, err)

	var got changeAnswer

	require.NoError(tb, json.Unmarshal(out.Body.StoredJSON(), &got))
	require.Len(tb, got.Flags, flags)

	return ctrl, input
}

// BenchmarkFlagChange measures the flag change handler for a flag set of 10, 100 and 1000 flags: once the hashes of
// the generation are known the cost does not depend on the number of flags.
func BenchmarkFlagChange(b *testing.B) {
	for _, flags := range []int{10, 100, 1000} {
		ctrl, input := newFlagChangeRoute(b, flags)

		b.Run("flags="+strconv.Itoa(flags), func(b *testing.B) {
			b.ReportAllocs()

			for b.Loop() {
				_, err := ctrl.Handle(b.Context(), input)
				if err != nil {
					require.NoError(b, err)
				}
			}
		})
	}
}

// The flag change handler allocates the same for 10 and for 1000 flags: it encodes no flag and copies no table. It is
// not parallel on purpose: AllocsPerRun counts the allocations of the parallel tests too.
func TestFlagChange_AllocationsDoNotDependOnTheFlagCount_AllocationsBudget(t *testing.T) {
	t.Chdir(t.TempDir())

	measure := func(flags int) float64 {
		ctrl, input := newFlagChangeRoute(t, flags)

		return testing.AllocsPerRun(50, func() {
			_, err := ctrl.Handle(t.Context(), input)
			assert.NoError(t, err)
		})
	}

	small, large := measure(10), measure(1000)

	assert.InDelta(t, small, large, 0, "allocations of a request: 10 flags, then 1000")
	assert.LessOrEqual(t, large, float64(10), "a request allocates a few objects, never one per flag")
}
