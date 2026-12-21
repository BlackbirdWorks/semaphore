package webhooknotifier_test

import (
	"io"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/notifier"
	"github.com/blackbirdworks/semaphore/notifier/webhooknotifier"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
	"github.com/blackbirdworks/semaphore/pkgs/signer"
	"github.com/blackbirdworks/semaphore/testhelpers/testclient"
)

// received is what the endpoint saw of a request that is still in flight.
type received struct {
	header http.Header
	body   string
}

// blockingEndpoint reports each request it receives and holds it until release is closed.
type blockingEndpoint struct {
	arrived chan received
	release chan struct{}
	url     string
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
			name: "custom headers",
			headers: map[string][]string{
				protocol.HeaderAuthorization: {"Bearer " + testsecret.Decode("dGVzdC10b2tlbg==")},
			},
			wantAuthorization: "Bearer " + testsecret.Decode("dGVzdC10b2tlbg=="),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			endpoint := newBlockingEndpoint(t)
			whNotifier := webhooknotifier.Notifier{
				HTTPClient:  testclient.New(t),
				EndpointURL: endpoint.url,
				Secret:      testSecret(),
				Headers:     tt.headers,
			}
			results := make(chan error, 2)

			// Keep both requests in flight; the second notification must not change the first request.
			captured := make([]received, 0, 2)

			for _, key := range []string{"first-flag", "second-flag"} {
				go func() {
					diff := notifier.DiffCache{Added: map[string]flagdef.Flag{key: &flagdef.InternalFlag{}}}
					results <- whNotifier.Notify(t.Context(), diff)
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

func newBlockingEndpoint(t *testing.T) *blockingEndpoint {
	t.Helper()

	endpoint := &blockingEndpoint{arrived: make(chan received, 2), release: make(chan struct{})}

	// Not httptest.NewServer: its Close drops the idle connections of http.DefaultTransport, which the other tests of
	// the package share, and a request of one of them fails with "CloseIdleConnections called".
	var lc net.ListenConfig

	listener, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)

	server := &http.Server{
		ReadHeaderTimeout: time.Minute,
		Handler: http.HandlerFunc(func(_ http.ResponseWriter, req *http.Request) {
			//nolint:errcheck // best-effort body read/copy in test fake
			body, _ := io.ReadAll(req.Body)
			endpoint.arrived <- received{header: req.Header.Clone(), body: string(body)}

			<-endpoint.release
		}),
	}
	done := make(chan struct{})

	go func() {
		defer close(done)

		//nolint:errcheck // listener close stops Serve during teardown
		_ = server.Serve(listener)
	}()

	t.Cleanup(func() {
		//nolint:errcheck // best-effort cleanup in test teardown
		_ = server.Close()

		<-done
	})

	endpoint.url = "http://" + listener.Addr().String()

	return endpoint
}

// assertSignedWith checks that the request is signed for its own body and carries the Authorization header.
func assertSignedWith(t *testing.T, req received, wantAuthorization string) {
	t.Helper()

	assert.Equal(t, signer.Sign([]byte(req.body), []byte(testSecret())), req.header.Get(xHubSignature256))
	assert.Equal(t, "application/json", req.header.Get(protocol.HeaderContentType))
	assert.Equal(t, wantAuthorization, req.header.Get(protocol.HeaderAuthorization))
}
