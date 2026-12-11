package storekit

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync/atomic"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/pkgs/httpclient"
	"github.com/blackbirdworks/semaphore/pkgs/httpsettings"
)

// ErrCloudRangeRefused is the cause of a request that a cloud client was about to send to resume a read that broke: one
// with a Range header, or a second one in a call. The stores ask for whole objects, so it would be a request behind the
// back of the reader and its budget.
var ErrCloudRangeRefused = errors.New("objectstore: a cloud store does not resume a broken read")

// cloudCleartext reports whether the endpoint is a cleartext one (a loopback emulator).
func cloudCleartext(endpoint string) bool {
	parsed, err := url.Parse(endpoint)

	return err == nil && strings.EqualFold(parsed.Scheme, SchemeHTTP)
}

// NewCloudTransport returns the transport both cloud stores send their requests with. A cleartext endpoint is
// connected to over a loopback address only, checked for the address that is dialled (the rule of the http store), and
// is never sent through a proxy. An https endpoint honours the proxy variables of the environment, as the cloud
// libraries do: that is how a host behind a corporate proxy reaches a cloud.
func NewCloudTransport(endpoint string) *http.Transport {
	dialer := &net.Dialer{Timeout: DefaultHTTPConnectTimeout}
	proxy := http.ProxyFromEnvironment

	if cloudCleartext(endpoint) {
		dialer.Control = LoopbackOnly
		proxy = nil
	}

	return &http.Transport{
		Proxy:                  proxy,
		DialContext:            dialer.DialContext,
		ForceAttemptHTTP2:      true,
		MaxIdleConns:           MaxIdle,
		MaxIdleConnsPerHost:    MaxIdle,
		IdleConnTimeout:        IdleTimeout,
		TLSHandshakeTimeout:    DefaultHTTPConnectTimeout,
		ResponseHeaderTimeout:  DefaultHTTPHeaderTimeout,
		MaxResponseHeaderBytes: MaxHeaderBytes,
		TLSClientConfig:        &tls.Config{MinVersion: tls.VersionTLS12},
	}
}

// NewCloudTransportWith is [NewCloudTransport] with the client section of the connection applied (the plain fields of
// the transport, see [httpsettings]). The proxy, the dialer, TLS and the size limit of the headers are not settable;
// the stores put the wrappers (tracing, whole objects only, the redirect policy) around the transport afterwards, so no
// key reaches them. The error is an [objectstore.ErrInvalidConfig] that names the key and never a value.
func NewCloudTransportWith(endpoint string, client map[string]any) (*http.Transport, error) {
	transport := NewCloudTransport(endpoint)

	err := httpsettings.Apply(transport, client, nil, "client")
	if err != nil {
		return nil, fmt.Errorf("%w: %w", objectstore.ErrInvalidConfig, err)
	}

	return transport, nil
}

// NewCloudClient returns the client of the stores: it follows a redirect to the same host only (the policy of the http
// store), so a credential that a library adds to every request never leaves the host that was configured.
func NewCloudClient(rt http.RoundTripper) *http.Client {
	return &http.Client{Transport: rt, CheckRedirect: HTTPRedirectPolicy(DefaultHTTPMaxRedirects)}
}

// maxCloudErrorBody bounds the body of an answer that is no success: the libraries read it whole to build their error,
// before the reader and its size limit see it.
const maxCloudErrorBody = 64 << 10

// callKey is the key of the count of requests of one call in its context.
type callKey struct{}

// WithOneRequest returns a context for one call of a store: the transport lets one request through for it (the
// redirects the client follows to the same host are part of that request).
func WithOneRequest(ctx context.Context) context.Context {
	return context.WithValue(ctx, callKey{}, new(atomic.Int32))
}

// WholeObjectsOnly wraps next so that it refuses a request with a Range header, and a second request of a call made
// with [WithOneRequest]: a whole-object read that broke before its first byte is reopened by the Google library from
// offset zero with no Range header, and again after each failure with no delay, so the header alone does not bound it.
// It also caps the body of an answer that is no success.
func WholeObjectsOnly(next http.RoundTripper) http.RoundTripper {
	return wholeObjectsOnly{next: next, closeIdle: httpclient.IdleCloserOf(next)}
}

type wholeObjectsOnly struct {
	next      http.RoundTripper
	closeIdle func()
}

// CloseIdleConnections closes the idle connections of the transport below, which [http.Client] looks for.
func (w wholeObjectsOnly) CloseIdleConnections() { w.closeIdle() }

// RoundTrip implements [http.RoundTripper].
func (w wholeObjectsOnly) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Header.Get("Range") != "" {
		return nil, ErrCloudRangeRefused
	}

	// req.Response is set on the requests a client makes to follow a redirect: they are not new requests of the call
	calls, counted := req.Context().Value(callKey{}).(*atomic.Int32)
	if counted && req.Response == nil && calls.Add(1) > 1 {
		return nil, ErrCloudRangeRefused
	}

	resp, err := w.next.RoundTrip(req)
	if err != nil {
		return nil, fmt.Errorf("cloud request: %w", err)
	}

	if resp.StatusCode >= http.StatusMultipleChoices {
		resp.Body = &cappedBody{Reader: io.LimitReader(resp.Body, maxCloudErrorBody), body: resp.Body}
	}

	return resp, nil
}

// cappedBody reads at most the bytes its limit allows and closes the original body.
type cappedBody struct {
	io.Reader

	body io.Closer
}

// Close implements [io.Closer].
func (c *cappedBody) Close() error {
	err := c.body.Close()
	if err != nil {
		return fmt.Errorf("cloud response body: %w", err)
	}

	return nil
}

// WithoutAddress drops the address from the error of a body that broke: a library that resumes a read reports the
// failure of the request it made, with its URL.
func WithoutAddress(err error) error {
	fetchErr, ok := errors.AsType[*objectstore.FetchError](err)
	if !ok {
		return err
	}

	urlErr, ok := errors.AsType[*url.Error](fetchErr.Err)
	if !ok {
		return err
	}

	scrubbed := *fetchErr
	scrubbed.Err = urlErr.Err

	return &scrubbed
}
