package manifestreader

import (
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strings"
)

// ErrCloudRangeRefused is the cause of a request with a Range header that a cloud client was about to send: the
// stores ask for whole objects, so a range request is the library resuming a read that broke, which would be a second
// request behind the back of the reader and its budget.
var ErrCloudRangeRefused = errors.New("manifestreader: a cloud store does not resume a broken read")

// cloudCleartext reports whether the endpoint is a cleartext one (a loopback emulator).
func cloudCleartext(endpoint string) bool {
	parsed, err := url.Parse(endpoint)

	return err == nil && strings.EqualFold(parsed.Scheme, schemeHTTP)
}

// newCloudTransport returns the transport both cloud stores send their requests with. A cleartext endpoint is
// connected to over a loopback address only, checked for the address that is dialled (the rule of the http store), and
// is never sent through a proxy. An https endpoint honours the proxy variables of the environment, as the cloud
// libraries do: that is how a host behind a corporate proxy reaches a cloud.
func newCloudTransport(endpoint string) *http.Transport {
	dialer := &net.Dialer{Timeout: DefaultHTTPConnectTimeout}
	proxy := http.ProxyFromEnvironment

	if cloudCleartext(endpoint) {
		dialer.Control = loopbackOnly
		proxy = nil
	}

	return &http.Transport{
		Proxy:                  proxy,
		DialContext:            dialer.DialContext,
		ForceAttemptHTTP2:      true,
		MaxIdleConns:           httpMaxIdle,
		MaxIdleConnsPerHost:    httpMaxIdle,
		IdleConnTimeout:        httpIdleTimeout,
		TLSHandshakeTimeout:    DefaultHTTPConnectTimeout,
		ResponseHeaderTimeout:  DefaultHTTPHeaderTimeout,
		MaxResponseHeaderBytes: httpMaxHeaderBytes,
		TLSClientConfig:        &tls.Config{MinVersion: tls.VersionTLS12},
	}
}

// newCloudClient returns the client of the stores: it follows a redirect to the same host only (the policy of the http
// store), so a credential that a library adds to every request never leaves the host that was configured.
func newCloudClient(rt http.RoundTripper) *http.Client {
	return &http.Client{Transport: rt, CheckRedirect: HTTPRedirectPolicy(DefaultHTTPMaxRedirects)}
}

// wholeObjectsOnly refuses a request with a Range header.
type wholeObjectsOnly struct{ next http.RoundTripper }

// RoundTrip implements [http.RoundTripper].
func (w wholeObjectsOnly) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Header.Get("Range") != "" {
		return nil, ErrCloudRangeRefused
	}

	resp, err := w.next.RoundTrip(req)
	if err != nil {
		return nil, fmt.Errorf("cloud request: %w", err)
	}

	return resp, nil
}

// withoutAddress drops the address from the error of a body that broke: a library that resumes a read reports the
// failure of the request it made, with its URL.
func withoutAddress(err error) error {
	fetchErr, ok := errors.AsType[*FetchError](err)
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
