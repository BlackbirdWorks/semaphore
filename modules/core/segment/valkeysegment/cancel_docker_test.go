//go:build docker

package valkeysegment_test

import (
	"context"
	"fmt"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/valkeysegment"
)

const segTwo = "two"

// With the client of the relay (auto pipelining) an evaluation of one, three or ten lookups over segments of both
// layouts is still one write of the client and one MULTI ... EXEC.
func TestE2E_AnEvaluationIsOneTransactionWithAutoPipelining(t *testing.T) {
	t.Parallel()

	for _, size := range []int{1, 3, 10} {
		t.Run(fmt.Sprintf("%d lookups", size), func(t *testing.T) {
			t.Parallel()

			srv := startServerImage(t, valkeyImage)
			opt := srv.option(plainDial)
			client := seed(t, opt)

			load(t, client, keyBeta, idAlice)
			load(t, client, "seg:{two}", idCarol)
			loadKey(t, client, flagPrefix+idAlice)

			prov := e2eProvider(t, opt, &valkeysegment.Options{
				MissingKey: valkeysegment.MissingUnknown, Timeout: e2eTimeout, Pipelining: valkeysegment.PipeliningAuto,
				Segments: map[string]valkeysegment.SegmentOptions{
					segBeta: {Key: keyBeta}, segTwo: {Key: "seg:{two}"},
					segFlags: {Layout: valkeysegment.LayoutKeys, Key: flagPrefix},
				},
				Observer: nil,
				Atomic:   nil,
				Logger:   nil,
				Tracing: tracing.Providers{
					TracerProvider: nil,
					MeterProvider:  nil,
					Propagator:     nil,
				},
				Now:              nil,
				Reconnects:       nil,
				KeyPrefix:        "",
				MaxIDBytes:       0,
				BlockingPipeline: 0,
				ConnWriteTimeout: 0,
				ConnectTimeout:   0,
				Retry:            false,
			})

			require.NoError(t, prov.Init(context.Background()))

			names := []string{segBeta, segTwo, segFlags}
			lookups := make([]segment.Lookup, size)

			for i := range lookups {
				lookups[i] = lk(names[i%len(names)], idAlice)
			}

			writes, multis, execs := srv.writes.Load(), calls(t, client, "multi"), calls(t, client, "exec")

			require.NoError(t, prov.Contains(context.Background(), lookups))
			assert.Equal(t, int64(1), srv.writes.Load()-writes, "one write of the client")
			assert.Equal(t, 1, calls(t, client, "multi")-multis, "one MULTI")
			assert.Equal(t, 1, calls(t, client, "exec")-execs, "one EXEC")
		})
	}
}
