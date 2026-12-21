package relayapp_test

import (
	"context"
	"net/http"
	"testing"
	"time"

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

			//nolint:errcheck // best-effort cleanup in test teardown
			_ = resp.Body.Close()
		},
	})
	rig.awaitGeneration(1)

	rig.cancel()
	assert.Equal(t, bootstrap.DefaultShutdownTimeout, rig.awaitTimeout())

	assert.Equal(t, http.StatusServiceUnavailable, <-statuses, "a new stream is refused while the relay shuts down")

	assert.Equal(t, 0, rig.awaitCode())
}

// A start that fails after the streams were built (the core refuses the admin keys) closes them with a context that is
// alive: no stream worker is left running when the start returns, and the close is not reported as a stream that
// did not stop.
func TestStartFailureJoinsTheStreams(t *testing.T) {
	t.Parallel()

	rig := startRelay(t, &rigOptions{extra: "auth:\n  adminKeys: [{fromEnv: ADMIN_MISSING}]\n"})

	assert.Equal(t, 1, rig.awaitCode())
	require.Contains(t, rig.stderr.String(), "auth.adminKeys")
	assert.Zero(t, goroutinesRunning(rig.label, "(*lane).run"), "the stream workers were joined")
	assert.NotContains(t, rig.stderr.String(), "the streams did not stop", "the close had a live bound")
}

// An open stream gets the same end with and without a drain delay: the delay only spreads out the wait, it changes
// nothing in what the client is told.
func TestShutdownClosesAnOpenStreamTheSameWithAndWithoutADrainDelay(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name  string
		extra string
	}{
		{name: "no drain delay", extra: "server:\n  shutdown: {drainDelay: 0s}\n"},
		{name: "drain delay", extra: "server:\n  shutdown: {drainDelay: 5s}\n"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := startRelay(t, &rigOptions{
				extra: tt.extra,
				// the delay passes at once: only what the client sees is compared
				drainWait: func(context.Context, time.Duration) error { return nil },
			})
			rig.awaitGeneration(1)

			client := dialResume(t, rig.client, rig.url, tenantKey, "")
			client.awaitConnected(t)

			// the delivery of a generation is queued after the generation is served, and a client with no id to resume
			// with may be told of the swap it connected at: the same state, never another one
			state := stateID(t, rig.url, tenantKey)

			rig.cancel()
			assert.Equal(t, bootstrap.DefaultShutdownTimeout, rig.awaitTimeout())

			var seen []wireEvent

			for got := range client.events {
				seen = append(seen, got)
			}

			for _, got := range seen {
				assert.Equal(t, state, got.id, "after the connection comment the stream only repeats the state held")
				assert.Empty(t, got.comment, "no comment, no other frame, before the stream ends with the server")
			}

			assert.Equal(t, 0, rig.awaitCode())
		})
	}
}
