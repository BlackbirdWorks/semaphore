package gopherstack

import (
	"bytes"
	"fmt"
	"io"
	"net/http"

	"github.com/blackbirdworks/semaphore/pkgs/boundedio"
	"github.com/blackbirdworks/semaphore/pkgs/httpclient"
)

// HTTPClient is the HTTP client of a test that talks to the emulator through an AWS SDK client, on transport.
//
// The request body of an SDK call is wrapped by smithy-go in a reader whose WriteTo returns [io.EOF] once the SDK
// closed it (aws/smithy-go#719). When a fast loopback server answers before net/http finished the request, net/http
// takes that for a failed write and closes the connection under the response that is being read: the call fails with
// "use of closed network connection" (or "unexpected EOF reading trailer"), and under CPU load the retries of the SDK
// can follow each other. The client sends every request body as one buffer, which net/http writes in one piece.
// Against AWS the request is the same on the wire.
func HTTPClient(transport http.RoundTripper) *http.Client {
	return &http.Client{Transport: bufferedBody{next: transport, closeIdle: httpclient.IdleCloserOf(transport)}}
}

// maxRequestBody bounds the body of a request that the client buffers: a limit that no call of a test comes near.
const maxRequestBody = 64 << 20

// bufferedBody reads the body of a request into memory before it hands the request to the next transport.
type bufferedBody struct {
	next http.RoundTripper
	// closeIdle closes the idle connections of next, when it has a pool.
	closeIdle func()
}

// RoundTrip sends r with its body replaced by a [bytes.Reader] of the same bytes, with its length and GetBody set.
func (b bufferedBody) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.Body == nil || r.Body == http.NoBody {
		return b.send(r)
	}

	data, err := boundedio.Read(r.Body, maxRequestBody)
	_ = r.Body.Close()

	if err != nil {
		return nil, fmt.Errorf("read the request body: %w", err)
	}

	r = r.Clone(r.Context())
	r.Body = io.NopCloser(bytes.NewReader(data))
	r.ContentLength = int64(len(data))
	r.GetBody = func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(data)), nil }

	return b.send(r)
}

// CloseIdleConnections closes the idle connections of the next transport, as [http.Client.CloseIdleConnections] asks.
func (b bufferedBody) CloseIdleConnections() { b.closeIdle() }

// send hands r to the next transport.
func (b bufferedBody) send(r *http.Request) (*http.Response, error) {
	resp, err := b.next.RoundTrip(r)
	if err != nil {
		return nil, fmt.Errorf("send the request: %w", err)
	}

	return resp, nil
}
