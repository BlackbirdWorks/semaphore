package relaycore_test

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
	"github.com/blackbirdworks/semaphore/testhelpers/httpfake"
	"github.com/blackbirdworks/semaphore/testhelpers/memhttp"
)

// The window of the request limit of a connection is elapsed time when the core has no clock injected: a system clock
// that is set back an hour does not keep the bucket empty, and the second that passes fills it.
func TestCore_DefaultClockRequestLimitFollowsElapsedTime(t *testing.T) {
	t.Parallel()

	clocktest.Isolated(t, func(t *testing.T, control *clocktest.Control) {
		t.Helper()

		synctest.Test(t, func(t *testing.T) {
			fake := httpfake.New(httpfake.ETag)
			fake.Put("flags/a.yaml", flagsYAML(1))
			fake.Put("sets/one.yaml", []byte(setFileOne))

			network := memhttp.New()
			network.Handle("flags.test", fake)

			opts := secretOptions(map[string]string{httpTokenEnv: httpToken()})
			deps, harness := newBubbleDeps(t, opts)
			deps.HTTPTransport = network

			doc := "version: 2\nconnections:\n  web:\n" +
				httpConn("https://flags.test", "    maxRequestsPerSecond: 2\n") +
				quietTail(httpSources("web", "sets/one.yaml"), "")

			harness.start(t, parse(t, doc, opts), deps)
			harness.settle(t)
			harness.awaitGeneration(t, 1)

			fake.Put("flags/a.yaml", flagsYAML(7))

			for range 3 {
				harness.poll(t)
			}

			require.Positive(t, harness.core.Status().RequestLimits[0].Refused)
			harness.wantServes(t, "key-one", flagruntime.RouteFlagSet, 1)

			control.StepWall(-time.Hour)
			control.StepElapsed(2 * time.Second)
			harness.poll(t)
			harness.awaitGeneration(t, 2)
			harness.wantServes(t, "key-one", flagruntime.RouteFlagSet, 7)
		})
	})
}
