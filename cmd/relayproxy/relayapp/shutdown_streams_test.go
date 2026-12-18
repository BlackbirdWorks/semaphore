package relayapp_test

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
)

// With no drain delay the replica still refuses new streams once the shutdown has begun: the streams are closed
// and the servers stop after that, and a stream that came in between would be left without an owner.
func TestShutdownRefusesNewStreamsWithoutADrainDelay(t *testing.T) {
	t.Parallel()

	statuses := make(chan int, 1)

	var rig *relayRig

	rig = startRelay(t, &rigOptions{
		extra: "server:\n  shutdown: {drainDelay: 0s}\n",
		onTimeout: func() {
			req, err := http.NewRequestWithContext(t.Context(), http.MethodGet,
				rig.url+ssePath+"?apiKey="+tenantKey, http.NoBody)
			if err != nil {
				statuses <- -1

				return
			}

			resp, err := rig.client.Do(req)
			if err != nil {
				statuses <- -1

				return
			}

			statuses <- resp.StatusCode

			_ = resp.Body.Close()
		},
	})
	rig.awaitGeneration(1)

	rig.cancel()
	assert.Equal(t, bootstrap.DefaultShutdownTimeout, rig.awaitTimeout())

	assert.Equal(t, http.StatusServiceUnavailable, <-statuses, "a new stream is refused while the relay shuts down")


	assert.Equal(t, 0, rig.awaitCode())
}

// A start that fails after the streams were built closes them with a context that is alive: no stream worker is
// left running when the start returns.
func TestStartFailureJoinsTheStreams(t *testing.T) {
	t.Parallel()

	rig := startRelay(t, &rigOptions{extra: "auth:\n  adminKeys: [{fromEnv: ADMIN_MISSING}]\n"})

	assert.Equal(t, 1, rig.awaitCode())
	require.Contains(t, rig.stderr.String(), "auth.adminKeys")
	assert.Zero(t, goroutinesRunning(rig.label, "(*lane).run"), "the stream workers were joined")
}
