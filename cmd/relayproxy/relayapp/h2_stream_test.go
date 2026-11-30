package relayapp_test

import (
	"bufio"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/bootstrap"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/corehttp"
)

const (
	ofrepBulkPath = "/ofrep/v1/evaluate/flags"
	v1EvalPath    = "/v1/feature/" + flagKey + "/eval"
)

// h2Call sends a request over the pinned HTTP/2 client and returns the protocol, the status and the body.
func h2Call(t *testing.T, client *http.Client, method, url, body string) (int, int, string) {
	t.Helper()

	req, err := http.NewRequestWithContext(t.Context(), method, url, strings.NewReader(body))
	require.NoError(t, err)

	req.Header.Set("X-Api-Key", tenantKey)
	req.Header.Set("Content-Type", "application/json")

	resp, err := client.Do(req)
	require.NoError(t, err)

	defer func() { _ = resp.Body.Close() }()

	data, err := io.ReadAll(resp.Body)
	require.NoError(t, err)

	return resp.ProtoMajor, resp.StatusCode, string(data)
}

// Over HTTP/2 with a generated certificate: the OFREP single and bulk evaluations, the /v1 evaluation and the SSE
// change stream (one event) work, and the shutdown ends the stream and exits with code 0.
func TestRunServesTheAPIAndTheStreamOverH2(t *testing.T) {
	t.Parallel()

	rig := startRelay(t, &rigOptions{extra: "auth:\n  adminKeys: [" + adminKey + "]\n" + h2Listener + "}\n"})
	rig.awaitGeneration(1)
	served := rig.presented(t)
	client := tlsClient(served, true)

	defer client.CloseIdleConnections()

	tests := []struct {
		name, method, path, body, wantBody string
	}{
		{
			name: "ofrep single", method: http.MethodPost, path: evalPath,
			body: `{"context":{"targetingKey":"u"}}`, wantBody: `"value":1`,
		},
		{
			name: "ofrep bulk", method: http.MethodPost, path: ofrepBulkPath,
			body: `{"context":{"targetingKey":"u"}}`, wantBody: `"key":"` + flagKey + `"`,
		},
		{
			name: "v1 evaluation", method: http.MethodPost, path: v1EvalPath,
			body: `{"evaluationContext":{"targetingKey":"u"},"defaultValue":0}`, wantBody: `"value":1`,
		},
	}

	for _, tt := range tests {
		proto, status, body := h2Call(t, client, tt.method, rig.tlsURL()+tt.path, tt.body)
		assert.Equal(t, 2, proto, tt.name)
		assert.Equal(t, http.StatusOK, status, tt.name)
		assert.Contains(t, body, tt.wantBody, tt.name)
	}

	// the SSE stream, over the same HTTP/2 connection
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, rig.tlsURL()+ssePath+"?apiKey="+tenantKey,
		http.NoBody)
	require.NoError(t, err)

	resp, err := client.Do(req)
	require.NoError(t, err)

	defer func() { _ = resp.Body.Close() }()

	require.Equal(t, http.StatusOK, resp.StatusCode)
	assert.Equal(t, 2, resp.ProtoMajor)
	assert.Contains(t, resp.Header.Get("Content-Type"), "text/event-stream")

	events := make(chan string, 8)
	ended := make(chan error, 1)

	go func() {
		scanner := bufio.NewScanner(resp.Body)
		for scanner.Scan() {
			if line := scanner.Text(); strings.HasPrefix(line, "data:") {
				events <- line
			}
		}

		ended <- scanner.Err()
	}()

	awaitOpenStreams(t, client, rig.tlsURL(), corehttp.ClientCounts{SSE: 1}, "the stream client is registered")

	rig.store.publish(2)
	rig.poll()

	select {
	case got := <-events:
		assert.Contains(t, got, "refetchEvaluation")
	case <-time.After(waitBound):
		require.FailNow(t, "the change did not arrive over HTTP/2")
	}

	// the shutdown closes the stream and drains the HTTP/2 connection
	rig.cancel()
	assert.Equal(t, bootstrap.DefaultShutdownTimeout, rig.awaitTimeout())

	select {
	case streamErr := <-ended:
		require.NoError(t, streamErr, "the stream ends cleanly")
	case <-time.After(waitBound):
		require.FailNow(t, "the stream was not closed by the shutdown")
	}

	assert.Equal(t, 0, rig.awaitCode())
	assert.NotContains(t, rig.stderr.String(), "stopped hard")
}
