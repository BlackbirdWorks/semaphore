package relaycore_test

import (
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
	"github.com/blackbirdworks/semaphore/testhelpers/httpfake"
)

// The window of the request limit of a connection is elapsed time when the core has no clock injected: a system clock
// that is set back an hour does not keep the bucket empty, and the second that passes fills it.
func TestCore_DefaultClockRequestLimitFollowsElapsedTime(t *testing.T) {
	t.Parallel()

	clocktest.Isolated(t, func(t *testing.T, control *clocktest.Control) {
		t.Helper()

		fake := httpfake.New(httpfake.ETag)
		srv := httptest.NewServer(fake)
		t.Cleanup(srv.Close)

		fake.Put("flags/a.yaml", flagsYAML(1))
		fake.Put("sets/one.yaml", []byte(setFileOne))

		hookURL, _ := hookServer(t)
		opts := secretOptions(map[string]string{httpTokenEnv: httpToken(), hookEnv: hookURL})
		deps, harness := newDeps(t, opts)

		limit := "    maxRequestsPerSecond: " + strconv.Itoa(2) + "\n"
		doc := "version: 2\nconnections:\n  web:\n" + httpConn(srv.URL, limit) +
			flagTail(httpSources("web", "sets/one.yaml"), "")

		harness.start(t, parse(t, doc, opts), deps)
		harness.settle(t)
		harness.awaitGeneration(t, 1)

		fake.Put("flags/a.yaml", flagsYAML(7))

		for range 3 {
			harness.poll(t)
		}

		require.Positive(t, harness.core.Status().RequestLimits[0].Refused)

		got, _ := harness.value("key-one")
		require.EqualValues(t, 1, got, "what was served stays while the requests are refused")

		control.StepWall(-time.Hour)
		control.StepElapsed(2 * time.Second)
		harness.poll(t)
		harness.awaitGeneration(t, 2)

		got, _ = harness.value("key-one")
		assert.EqualValues(t, 7, got)
	})
}
