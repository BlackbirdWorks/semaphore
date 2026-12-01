package httpclient

import (
	"net/http"
	"time"

	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

var _ HTTPClient = (*http.Client)(nil)

const defaultHTTPTimeout = 10 * time.Second

// HTTPClient is an interface over [http.Client] to make mock easier.
type HTTPClient interface {
	Do(req *http.Request) (*http.Response, error)
}

// DefaultHTTPClient returns an HTTP client with the default timeout.
func DefaultHTTPClient() *http.Client {
	return NewHTTPClient(defaultHTTPTimeout, nil)
}

// WithTimeout returns an HTTP client with the given timeout.
func WithTimeout(timeout time.Duration) *http.Client {
	return NewHTTPClient(timeout, nil)
}

// NewHTTPClient returns an HTTP client with the given timeout and transport.
func NewHTTPClient(timeout time.Duration, transport http.RoundTripper) *http.Client {
	if timeout <= 0 {
		timeout = defaultHTTPTimeout
	}

	return &http.Client{
		Timeout:   timeout,
		Transport: transport,
	}
}

// NewTracedHTTPClient is [NewHTTPClient] with the instrumentation of the relay: the requests have client spans and carry
// the trace context and the baggage (see [tracing.Providers.Transport]). With tracing off it is [NewHTTPClient]
// exactly: the transport is not wrapped.
func NewTracedHTTPClient(timeout time.Duration, transport http.RoundTripper, providers tracing.Providers) *http.Client {
	return NewHTTPClient(timeout, providers.Transport(transport))
}
