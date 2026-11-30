package webhooknotifier_test

import (
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/protocol"
	"github.com/blackbirdworks/semaphore/internal/signer"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/notifier"
	"github.com/blackbirdworks/semaphore/notifier/webhooknotifier"
)

// received is what the endpoint saw of a request that is still in flight.
type received struct {
	header http.Header
	body   string
}

// Two notifications of one notifier that are in flight together must not change each other's request: each one is
// signed and carries the headers of the configuration.
func TestNotifier_Notify_concurrent(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		headers map[string][]string
		// wantAuthorization is the Authorization header of both requests
		wantAuthorization string
	}{
		{name: "nil headers", wantAuthorization: ""},
		{
			name:              "custom headers",
			headers:           map[string][]string{protocol.HeaderAuthorization: {"Bearer test-token"}},
			wantAuthorization: "Bearer test-token",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			endpoint := newBlockingEndpoint(t)
			whNotifier := webhooknotifier.Notifier{EndpointURL: endpoint.url, Secret: testSecret, Headers: tt.headers}
			results := make(chan error, 2)

			// Keep both requests in flight; the second notification must not change the first request.
			captured := make([]received, 0, 2)

			for _, key := range []string{"first-flag", "second-flag"} {
				go func() {
					results <- whNotifier.Notify(notifier.DiffCache{Added: map[string]flagdef.Flag{key: &flagdef.InternalFlag{}}})
				}()

				captured = append(captured, <-endpoint.arrived)
			}

			for _, req := range captured {
				assertSignedWith(t, req, tt.wantAuthorization)
			}

			close(endpoint.release)
			require.NoError(t, <-results)
			require.NoError(t, <-results)
		})
	}
}

// blockingEndpoint reports each request it receives and holds it until release is closed.
type blockingEndpoint struct {
	arrived chan received
	release chan struct{}
	url     string
}

func newBlockingEndpoint(t *testing.T) *blockingEndpoint {
	t.Helper()

	endpoint := &blockingEndpoint{arrived: make(chan received, 2), release: make(chan struct{})}
	server := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, req *http.Request) {
		body, _ := io.ReadAll(req.Body)
		endpoint.arrived <- received{header: req.Header.Clone(), body: string(body)}

		<-endpoint.release
	}))
	t.Cleanup(server.Close)

	endpoint.url = server.URL

	return endpoint
}

// assertSignedWith checks that the request is signed for its own body and carries the Authorization header.
func assertSignedWith(t *testing.T, req received, wantAuthorization string) {
	t.Helper()

	assert.Equal(t, signer.Sign([]byte(req.body), []byte(testSecret)), req.header.Get(xHubSignature256))
	assert.Equal(t, "application/json", req.header.Get(protocol.HeaderContentType))
	assert.Equal(t, wantAuthorization, req.header.Get(protocol.HeaderAuthorization))
}
